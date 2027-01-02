#include "duckdb.hpp"

#include "google/cloud/bigquery/storage/v1/arrow.pb.h"
#include "google/cloud/common_options.h"
#include "google/cloud/grpc_options.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/ipc/writer.h>
#include <arrow/util/iterator.h>

#include <iostream>

#include "bigquery_arrow_reader.hpp"
#include "bigquery_settings.hpp"
#include "bigquery_utils.hpp"

namespace duckdb {
namespace bigquery {

using BatchPtr = std::shared_ptr<arrow::RecordBatch>;
using BatchIterator = arrow::Iterator<BatchPtr>;

class IteratorBatchReader : public arrow::RecordBatchReader {
public:
    explicit IteratorBatchReader(BatchIterator iterator, std::shared_ptr<arrow::Schema> schema)
        : iterator_(std::move(iterator)), schema_(std::move(schema)) {
    }

    std::shared_ptr<arrow::Schema> schema() const override {
        return schema_;
    }

    arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch> *out) override {
        ARROW_ASSIGN_OR_RAISE(auto batch, iterator_.Next());
        *out = std::move(batch);
        return arrow::Status::OK();
    }

private:
    BatchIterator iterator_;
    std::shared_ptr<arrow::Schema> schema_;
};

struct BigqueryStreamState {
    shared_ptr<BigqueryArrowReader> reader;
    unique_ptr<google::cloud::bigquery_storage_v1::BigQueryReadClient> read_client;
    shared_ptr<google::cloud::bigquery::storage::v1::ReadStream> stream;
    shared_ptr<atomic<idx_t>> next_stream;

    google::cloud::StreamRange<google::cloud::bigquery::storage::v1::ReadRowsResponse> range;
    google::cloud::StreamRange<google::cloud::bigquery::storage::v1::ReadRowsResponse>::iterator it;

    bool range_open = false;
};

static std::shared_ptr<arrow::Schema> SchemaWithDecimal256AsString(const std::shared_ptr<arrow::Schema> &schema) {
    arrow::FieldVector new_fields;
    bool changed = false;
    for (const auto &field : schema->fields()) {
        if (field->type()->id() == arrow::Type::DECIMAL256) {
            new_fields.push_back(arrow::field(field->name(), arrow::utf8(), field->nullable()));
            changed = true;
        } else {
            new_fields.push_back(field);
        }
    }
    return changed ? arrow::schema(std::move(new_fields)) : schema;
}

static std::shared_ptr<arrow::RecordBatch> ConvertDecimal256ToString(
    const std::shared_ptr<arrow::RecordBatch> &batch,
    const std::shared_ptr<arrow::Schema> &target_schema) {
    std::vector<std::shared_ptr<arrow::Array>> columns;
    bool changed = false;
    for (int i = 0; i < batch->num_columns(); ++i) {
        auto col = batch->column(i);
        if (col->type_id() == arrow::Type::DECIMAL256) {
            auto dec = std::static_pointer_cast<arrow::Decimal256Array>(col);
            arrow::StringBuilder builder;
            for (int64_t row = 0; row < col->length(); ++row) {
                if (dec->IsNull(row)) {
                    (void)builder.AppendNull();
                } else {
                    (void)builder.Append(dec->FormatValue(row));
                }
            }
            std::shared_ptr<arrow::Array> str_array;
            (void)builder.Finish(&str_array);
            columns.push_back(std::move(str_array));
            changed = true;
        } else {
            columns.push_back(col);
        }
    }
    return changed ? arrow::RecordBatch::Make(target_schema, batch->num_rows(), std::move(columns)) : batch;
}

unique_ptr<ArrowArrayStreamWrapper> BigqueryStreamFactory::ProduceStream(ArrowStreamParameters &) {

    const idx_t first_idx = next_stream->fetch_add(1);
    auto bq_stream = reader->GetStream(first_idx);

    auto modified_schema = SchemaWithDecimal256AsString(reader->GetSchema());

    auto wrapper = make_uniq<ArrowArrayStreamWrapper>();
    if (!bq_stream) {
        auto empty_iter = arrow::MakeEmptyIterator<std::shared_ptr<arrow::RecordBatch>>();
        auto empty_reader = std::make_shared<IteratorBatchReader>(std::move(empty_iter), modified_schema);
        auto status = arrow::ExportRecordBatchReader(empty_reader, &wrapper->arrow_array_stream);
        if (!status.ok()) {
            throw BinderException("Arrow export (empty stream) failed: " + status.ToString());
        }
        return wrapper;
    }

    auto st = std::make_shared<BigqueryStreamState>();
    st->reader = reader;
    st->read_client = reader->CreateReadClient();
    st->next_stream = next_stream;
    st->stream = bq_stream;

    auto iter = arrow::MakeFunctionIterator([st, modified_schema]() -> arrow::Result<BatchPtr> {
        while (true) {
            if (!st->range_open) {
                st->range = st->read_client->ReadRows(st->stream->name(), 0);
                st->it = st->range.begin();
                st->range_open = true;
            }

            if (st->it == st->range.end()) {
                const idx_t next = st->next_stream->fetch_add(1);
                st->stream = st->reader->GetStream(next);
                if (!st->stream) {
                    return nullptr;
                }
                st->range_open = false;
                continue;
            }

            auto &resp_or = *st->it;
            if (!resp_or) {
                auto status = resp_or.status();
                if (status.code() == google::cloud::StatusCode::kPermissionDenied) {
                    return arrow::Status::IOError(
                        "BigQuery Storage Read API permission denied while reading rows for " +
                        st->reader->GetTableRef().TableString() +
                        ".\n"
                        "\n"
                        "This path requires both table/view read access and permission to create and use read "
                        "sessions.\n"
                        "\n"
                        "Required permissions usually include:\n"
                        "  - bigquery.tables.getData on the referenced table or view\n"
                        "  - bigquery.readsessions.create on the project\n"
                        "  - bigquery.readsessions.getData and bigquery.readsessions.update on the table or higher\n"
                        "\n"
                        "Error details: " +
                        status.message());
                }
                return arrow::Status::IOError("ReadRows error: " + resp_or.status().message());
            }
            if (!resp_or->has_arrow_record_batch()) {
                st->it++;
                continue;
            }

            const auto &arrow_msg = resp_or->arrow_record_batch();
            ARROW_ASSIGN_OR_RAISE(auto batch, st->reader->ReadBatch(arrow_msg));
            st->it++;
            if (!batch) {
                return arrow::Status::IOError("Arrow deserialization failed");
            }

            return ConvertDecimal256ToString(batch, modified_schema);
        }
    });

    auto rb_reader = std::make_shared<IteratorBatchReader>(std::move(iter), modified_schema);

    auto export_status = arrow::ExportRecordBatchReader(rb_reader, &wrapper->arrow_array_stream);
    if (!export_status.ok()) {
        throw BinderException("Arrow export failed: " + export_status.ToString());
    }

    return wrapper;
}

static std::shared_ptr<arrow::Field> NormalizeTimestampForDuckDB(const std::shared_ptr<arrow::Field> &field) {
    const auto &type = *field->type();
    switch (type.id()) {
    case arrow::Type::TIMESTAMP: {
        const auto &timestamp = static_cast<const arrow::TimestampType &>(type);
        if (timestamp.unit() == arrow::TimeUnit::MICRO && timestamp.timezone() == "UTC") {
            return field->WithType(arrow::timestamp(arrow::TimeUnit::MICRO));
        }
        break;
    }
    case arrow::Type::LIST: {
        const auto &list = static_cast<const arrow::ListType &>(type);
        auto child = NormalizeTimestampForDuckDB(list.value_field());
        return field->WithType(arrow::list(std::move(child)));
    }
    case arrow::Type::STRUCT: {
        const auto &record = static_cast<const arrow::StructType &>(type);
        arrow::FieldVector fields;
        fields.reserve(record.num_fields());
        for (const auto &child : record.fields()) {
            fields.push_back(NormalizeTimestampForDuckDB(child));
        }
        return field->WithType(arrow::struct_(std::move(fields)));
    }
    default:
        break;
    }
    return field;
}

void BigqueryStreamFactory::GetSchema(ArrowSchema &schema) {

    auto arrow_schema = SchemaWithDecimal256AsString(reader->GetSchema());
    // DuckDB exposes BigQuery timestamps as UTC wall-clock microseconds.
    arrow::FieldVector fields;
    fields.reserve(arrow_schema->num_fields());
    for (const auto &field : arrow_schema->fields()) {
        fields.push_back(NormalizeTimestampForDuckDB(field));
    }
    auto status = arrow::ExportSchema(*arrow::schema(std::move(fields)), &schema);
    if (!status.ok()) {
        throw BinderException("Arrow export failed: " + status.ToString());
    }
}

BigqueryArrowReader::BigqueryArrowReader(const BigqueryTableRef table_ref,
                                         const string billing_project_id,
                                         idx_t num_streams,
                                         const google::cloud::Options &options,
                                         const vector<string> &selected_columns,
                                         const string &filter_condition)
    : table_ref(table_ref), billing_project_id(billing_project_id), num_streams(num_streams), options(options),
      localhost_test_env(false) {
    if (options.has<google::cloud::EndpointOption>()) {
        localhost_test_env = true;
    }

    const string parent = BigqueryUtils::FormatParentString(billing_project_id);
    const string table_string = table_ref.TableString();

    read_connection = google::cloud::bigquery_storage_v1::MakeBigQueryReadConnection(options);
    read_client = make_uniq<google::cloud::bigquery_storage_v1::BigQueryReadClient>(read_connection);

    auto session = google::cloud::bigquery::storage::v1::ReadSession();
    session.set_table(table_string);
    session.set_data_format(google::cloud::bigquery::storage::v1::DataFormat::ARROW);

    auto *read_options = session.mutable_read_options();
    auto arrow_options = read_options->mutable_arrow_serialization_options();
    arrow_options->set_buffer_compression(BigquerySettings::GetArrowCompressionCodec());

    if (!selected_columns.empty()) {
        if (BigquerySettings::DebugQueryPrint()) {
            std::cout << "BigQuery selected fields: " << StringUtil::Join(selected_columns, ", ") << std::endl;
        }
        for (const auto &column : selected_columns) {
            read_options->add_selected_fields(column);
        }
    }
    if (!filter_condition.empty()) {
        if (BigquerySettings::DebugQueryPrint()) {
            std::cout << "BigQuery row restrictions: " << filter_condition << std::endl;
        }
        read_options->set_row_restriction(filter_condition);
    }

    auto new_session = read_client->CreateReadSession(parent, session, num_streams);
    if (!new_session) {
        auto status = new_session.status();
        if (status.code() == google::cloud::StatusCode::kPermissionDenied) {
            throw PermissionException(
                "BigQuery Storage Read API permission denied while creating a read session for %s.\n"
                "\n"
                "This path requires both table/view read access and permission to create and use read sessions.\n"
                "\n"
                "Required permissions usually include:\n"
                "  - bigquery.tables.getData on the referenced table or view\n"
                "  - bigquery.readsessions.create on the project\n"
                "  - bigquery.readsessions.getData and bigquery.readsessions.update on the table or higher\n"
                "\n"
                "Common predefined roles:\n"
                "  - roles/bigquery.dataViewer on the referenced dataset, table, or view\n"
                "  - roles/bigquery.readSessionUser on the project that creates the read session\n"
                "\n"
                "Error details: %s",
                table_string,
                status.message());
        }
        throw BigqueryReadSessionException(status);
    }

    read_session = make_uniq<google::cloud::bigquery::storage::v1::ReadSession>(std::move(new_session.value()));
    streams.reserve(read_session->streams_size());
    for (int stream_idx = 0; stream_idx < read_session->streams_size(); stream_idx++) {
        streams.push_back(read_session->streams(stream_idx));
    }
}

shared_ptr<google::cloud::bigquery::storage::v1::ReadStream> BigqueryArrowReader::GetStream(idx_t stream_idx) {
    if (!read_session) {
        throw BinderException("Read session is not initialized.");
    }
    if (stream_idx >= static_cast<idx_t>(streams.size())) {
        return nullptr;
    }
    return make_shared_ptr<google::cloud::bigquery::storage::v1::ReadStream>(streams[stream_idx]);
}

std::shared_ptr<arrow::Schema> BigqueryArrowReader::GetSchema() {
    if (!arrow_schema) {
        if (!read_session) {
            throw BinderException("Read session is not initialized.");
        }
        arrow_schema = ReadSchema(read_session->arrow_schema());
    }
    return arrow_schema;
}

idx_t BigqueryArrowReader::GetStreamCount() const {
    if (!read_session) {
        throw BinderException("Read session is not initialized.");
    }
    return static_cast<idx_t>(streams.size());
}

unique_ptr<google::cloud::bigquery_storage_v1::BigQueryReadClient> BigqueryArrowReader::CreateReadClient() const {
    if (!read_connection) {
        throw BinderException("Read connection is not initialized.");
    }
    return make_uniq<google::cloud::bigquery_storage_v1::BigQueryReadClient>(read_connection);
}

std::shared_ptr<arrow::Schema> BigqueryArrowReader::ReadSchema(
    const google::cloud::bigquery::storage::v1::ArrowSchema &schema) {
    const auto &serialized = schema.serialized_schema();
    auto buffer_ptr = arrow::Buffer::Wrap(serialized.data(), serialized.size());
    arrow::io::BufferReader buffer_reader(buffer_ptr);
    auto arrow_schema_res = arrow::ipc::ReadSchema(&buffer_reader, nullptr);
    if (!arrow_schema_res.ok()) {
        throw BinderException("Error reading Arrow schema: " + arrow_schema_res.status().message());
    }
    return arrow_schema_res.ValueOrDie();
}

arrow::Result<BatchPtr> BigqueryArrowReader::ReadBatch(
    const google::cloud::bigquery::storage::v1::ArrowRecordBatch &batch) {
    if (localhost_test_env) {
        auto arrow_buffer = arrow::Buffer::FromString(batch.serialized_record_batch());
        arrow::io::BufferReader buffer_reader(arrow_buffer);
        ARROW_ASSIGN_OR_RAISE(auto arrow_reader, arrow::ipc::RecordBatchStreamReader::Open(&buffer_reader));

        // Custom endpoints send self-contained IPC streams. DuckDB uses the read session's column positions.
        // Check the first IPC schema and assume it stays constant across all streams in this session.
        CallOnce(ipc_schema_once, [&] {
            const auto expected = GetSchema();
            const auto actual = arrow_reader->schema();
            if (!expected->Equals(*actual)) {
                ipc_schema_status = arrow::Status::Invalid("BigQuery Arrow schema mismatch for ",
                                                           table_ref.TableString(),
                                                           ": read session expected ",
                                                           expected->ToString(),
                                                           ", got ",
                                                           actual->ToString());
            }
        });
        ARROW_RETURN_NOT_OK(ipc_schema_status);
        return arrow_reader->Next();
    }

    auto arrow_buffer =
        arrow::Buffer::Wrap(batch.serialized_record_batch().data(), batch.serialized_record_batch().size());
    arrow::io::BufferReader buffer_reader(arrow_buffer);
    auto options = arrow::ipc::IpcReadOptions::Defaults();
    options.use_threads = true;
    return arrow::ipc::ReadRecordBatch(GetSchema(), nullptr, options, &buffer_reader);
}

int64_t BigqueryArrowReader::GetEstimatedRowCount() {
    if (!read_session) {
        throw BinderException("Read session is not initialized.");
    }
    return read_session->estimated_row_count();
}

BigqueryTableRef BigqueryArrowReader::GetTableRef() const {
    return table_ref;
}

} // namespace bigquery
} // namespace duckdb

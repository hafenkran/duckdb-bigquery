#include <algorithm>
#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <charconv>
#include <iostream>
#include <limits>
#include <regex>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>

#include "duckdb.hpp"
#include "duckdb/common/enums/catalog_type.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/index_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/parser/keyword_helper.hpp"

#include "duckdb/planner/filter/conjunction_filter.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/null_filter.hpp"
#include "duckdb/planner/filter/struct_filter.hpp"

#include "bigquery_utils.hpp"


namespace duckdb {
namespace bigquery {

constexpr int BQ_NUMERIC_PRECISION_DEFAULT = 38;
constexpr int BQ_NUMERIC_SCALE_DEFAULT = 9;
constexpr int BQ_BIGNUMERIC_PRECISION_DEFAULT = 76;
constexpr int BQ_BIGNUMERIC_SCALE_DEFAULT = 38;
constexpr int DUCKDB_DECIMAL_PRECISION_MAX = 38;
constexpr int DUCKDB_DECIMAL_SCALE_MAX = 38;

class BigqueryTypeException : public BinderException {
public:
    explicit BigqueryTypeException(const string &msg) : BinderException(msg) {
    }

    static BigqueryTypeException UnsupportedPrecision(int precision, const string &type) {
        return BigqueryTypeException("DuckDB only supports precision between 1 and " +
                                     std::to_string(DUCKDB_DECIMAL_PRECISION_MAX) + ". Invalid precision '" +
                                     std::to_string(precision) + "' specified for type '" + type + "'.");
    }

    static BigqueryTypeException UnsupportedScale(int scale, const string &type) {
        return BigqueryTypeException("DuckDB only supports scale between 0 and " +
                                     std::to_string(DUCKDB_DECIMAL_SCALE_MAX) + ". Invalid scale '" +
                                     std::to_string(scale) + "' specified for type '" + type + "'.");
    }

    static BigqueryTypeException BignumericNotSupported() {
        return BigqueryTypeException("BIGNUMERIC type is not supported. "
                                     "DuckDB's DECIMAL type supports precision 1-" +
                                     std::to_string(DUCKDB_DECIMAL_PRECISION_MAX) + ", but BIGNUMERIC has precision " +
                                     std::to_string(BQ_BIGNUMERIC_PRECISION_DEFAULT) + ".");
    }
};


BigqueryConfig BigqueryConfig::FromDSN(const std::string &connection_string) {
    std::string billing_project_id, project_id, dataset_id, api_endpoint, grpc_endpoint;

    std::istringstream stream(connection_string);
    std::string segment;

    // Parse the first segment, assuming it could be a special table string
    std::getline(stream, segment, ' ');
    if (segment.find('=') == std::string::npos) {
        auto table_ref = BigqueryUtils::ParseTableString(segment);
        project_id = table_ref.project_id;
        dataset_id = table_ref.dataset_id;

        // Optional error handling if table ID should not be present
        if (table_ref.HasTableId()) {
            throw std::invalid_argument("Table ID is not supported in the connection string");
        }
        if (project_id.find_first_of("/ \t\r\n\f\v") != std::string::npos) {
            throw std::invalid_argument("Invalid project ID in connection string: " + project_id);
        }
        if (std::any_of(dataset_id.begin(), dataset_id.end(), [](char c) {
                return c != '_' && !StringUtil::CharacterIsAlphaNumeric(c);
            })) {
            throw std::invalid_argument("Invalid dataset ID in connection string: " + dataset_id);
        }
    } else {
        // reset stream to parse key=value pairs
        stream.str(connection_string);
        stream.clear();
    }

    // extract key=value pairs from the rest of the connection string
    while (std::getline(stream, segment, ' ')) {
        size_t equal_pos = segment.find('=');
        if (equal_pos != std::string::npos) {
            std::string key = segment.substr(0, equal_pos);
            std::string value = segment.substr(equal_pos + 1);

            // Assign values based on the key
            if (key == "project") {
                project_id = value;
            } else if (key == "dataset") {
                dataset_id = value;
            } else if (key == "billing_project") {
                billing_project_id = value;
            } else if (key == "api_endpoint") {
                api_endpoint = value;
            } else if (key == "grpc_endpoint") {
                grpc_endpoint = value;
            } else {
                throw std::invalid_argument("Unknown key in connection string: " + key);
            }
        } else {
            throw std::invalid_argument("Invalid segment in connection string: " + segment);
        }
    }

    return BigqueryConfig(project_id)
        .SetDatasetId(dataset_id)
        .SetBillingProjectId(billing_project_id)
        .SetApiEndpoint(api_endpoint)
        .SetGrpcEndpoint(grpc_endpoint);
}

BigqueryTableRef BigqueryUtils::ParseTableString(const string &table_string) {
    BigqueryTableRef result;

    std::vector<std::regex> patterns{
        // For projects/<project_id>/datasets/<dataset_id>/tables/<table_id>
        std::regex(R"(projects/([^/]+)/datasets/([^/]+)/tables/([^/]+))"),
        // For <project_id>:<dataset_id>.<table_id>
        std::regex(R"(([^:]+):([^\.]+)\.([^\.]+))"),
        // For <project_id>.<dataset_id>.<table_id>
        std::regex(R"(([^\.]+)\.([^\.]+)\.([^\.]+))"),

        // For <project_id>:<dataset_id> (without table_id)
        std::regex(R"(([^:]+):([^\.]+))"),
        // And <project_id>.<dataset_id> (without table_id, same as above but with dot)
        std::regex(R"(([^\.]+)\.([^\.]+))"),
        // For projects/<project_id>/datasets/<dataset_id>
        std::regex(R"(projects/([^/]+)/datasets/([^/]+))"),

        // Just <project_id>
        std::regex(R"(^([^:/\.]+)$)"),
        // Just projects/<project_id>
        std::regex(R"(^projects/([^/]+)$)"),
    };

    std::smatch matches;
    for (const auto &pattern : patterns) {
        if (std::regex_match(table_string, matches, pattern)) {
            if (matches.size() >= 2) {
                result.project_id = matches[1].str();
            }
            if (matches.size() >= 3) {
                result.dataset_id = matches[2].str();
            }
            if (matches.size() >= 4) {
                result.table_id = matches[3].str();
            }
            return result;
        }
    }

    throw std::invalid_argument("Invalid table string: " + table_string);
}

BigqueryTableRef BigqueryUtils::ParseDatasetTableString(const string &table_string) {
    std::regex pattern(R"(([^\.]+)\.([^\.]+))");
    std::smatch matches;
    if (!std::regex_match(table_string, matches, pattern) || matches.size() != 3) {
        throw std::invalid_argument("Invalid destination table string: " + table_string +
                                    ". Expected format: dataset.table");
    }

    BigqueryTableRef result;
    result.dataset_id = matches[1].str();
    result.table_id = matches[2].str();
    return result;
}

std::string BigqueryUtils::FormatParentString(const string &project) {
    return "projects/" + project;
}

std::string BigqueryUtils::FormatTableString(const std::string &project_id,
                                             const std::string &dataset_id,
                                             const std::string &table_id) {
    std::string result = "projects/" + project_id + "/datasets/" + dataset_id;
    if (!table_id.empty()) {
        result += "/tables/" + table_id;
    }
    return result;
}

std::string BigqueryUtils::FormatTableStringSimple(const std::string &project_id,
                                                   const std::string &dataset_id,
                                                   const std::string &table_id) {
    std::string result = project_id + "." + dataset_id;
    if (!table_id.empty()) {
        result += "." + table_id;
    }
    return result;
}

std::string BigqueryUtils::FormatTableString(const BigqueryTableRef &table_ref) {
    return FormatTableString(table_ref.project_id, table_ref.dataset_id, table_ref.table_id);
}

std::string BigqueryUtils::FormatTableStringSimple(const BigqueryTableRef &table_ref) {
    return FormatTableStringSimple(table_ref.project_id, table_ref.dataset_id, table_ref.table_id);
}

LogicalType BigqueryUtils::FieldSchemaToLogicalType(const google::cloud::bigquery::v2::TableFieldSchema &field) {
    const auto &bigquery_type = field.type();
    const auto repeated = field.mode() == "REPEATED";

    LogicalType type;
    if (bigquery_type == "STRING") {
        type = LogicalType::VARCHAR;
    } else if (bigquery_type == "JSON") {
        type = LogicalType::VARCHAR;
    } else if (bigquery_type == "BYTES") {
        type = LogicalType::BLOB;
    } else if (bigquery_type == "INTEGER") {
        type = LogicalType::BIGINT;
    } else if (bigquery_type == "INT64") {
        type = LogicalType::BIGINT;
    } else if (bigquery_type == "FLOAT") {
        type = LogicalType::DOUBLE;
    } else if (bigquery_type == "FLOAT64") {
        type = LogicalType::DOUBLE;
    } else if (bigquery_type == "BOOLEAN" || bigquery_type == "BOOL") {
        type = LogicalType::BOOLEAN;
    } else if (bigquery_type == "DATE") {
        type = LogicalType::DATE;
    } else if (bigquery_type == "TIME") {
        type = LogicalType::TIME;
    } else if (bigquery_type == "DATETIME") {
        type = LogicalType::TIMESTAMP;
    } else if (bigquery_type == "TIMESTAMP") {
        type = LogicalType::TIMESTAMP;
    } else if (bigquery_type == "INTERVAL") {
        type = LogicalType::INTERVAL;
    } else if (bigquery_type == "NUMERIC") {
        type = BigqueryUtils::FieldSchemaNumericToLogicalType(field);
    } else if (bigquery_type == "BIGNUMERIC") {
        type = BigqueryUtils::FieldSchemaNumericToLogicalType(field);
    } else if (bigquery_type == "GEOGRAPHY") {
        type = LogicalType::GEOMETRY("OGC:CRS84");
    } else if (bigquery_type == "STRUCT" || bigquery_type == "RECORD") {
        child_list_t<LogicalType> new_types;
        for (auto &child : field.fields()) {
            new_types.push_back(make_pair(Identifier(child.name()), FieldSchemaToLogicalType(child)));
        }
        type = LogicalType::STRUCT(std::move(new_types));
    } else {
        throw InternalException("Unknown BigQuery Type: " + bigquery_type);
    }
    if (repeated) {
        type = LogicalType::LIST(type);
    }


    return type;
}

LogicalType BigqueryUtils::FieldSchemaNumericToLogicalType(const google::cloud::bigquery::v2::TableFieldSchema &field) {
    auto precision = field.precision();
    auto scale = field.scale();

    // If no precision and scale are provided, BigQuery assumes default max values
    if (precision == 0 && scale == 0) {
        precision = BQ_NUMERIC_PRECISION_DEFAULT;
        scale = BQ_NUMERIC_SCALE_DEFAULT;
    }

    const auto &bigquery_type = field.type();
    if (bigquery_type == "BIGNUMERIC") {
        // BIGNUMERIC precision (76) exceeds DuckDB's DECIMAL max (38); read as VARCHAR.
        return LogicalType::VARCHAR;
    }
    if (precision < 1 || precision > DUCKDB_DECIMAL_PRECISION_MAX) {
        throw BinderException("DuckDB only supports precision between 1 and " +
                              std::to_string(DUCKDB_DECIMAL_PRECISION_MAX) + " for NUMERIC/BIGNUMERIC fields.");
    }
    if (scale < 0 || scale > DUCKDB_DECIMAL_SCALE_MAX) {
        throw BinderException("DuckDB only supports scale between 0 and " + std::to_string(DUCKDB_DECIMAL_SCALE_MAX) +
                              " for NUMERIC/BIGNUMERIC fields.");
    }
    if (precision - scale < 1 || precision - scale > DUCKDB_DECIMAL_PRECISION_MAX) {
        throw BinderException("Difference between precision and scale must be at least 1 and at most " +
                              std::to_string(DUCKDB_DECIMAL_PRECISION_MAX) + " for NUMERIC/BIGNUMERIC fields.");
    }

    return LogicalType::DECIMAL(precision, scale);
}

LogicalType BigqueryUtils::ArrowTypeToLogicalType(const std::shared_ptr<arrow::DataType> &arrow_type) {
    switch (arrow_type->id()) {
    case arrow::Type::BOOL:
        return LogicalType::BOOLEAN;
    case arrow::Type::INT32:
        return LogicalType::INTEGER;
    case arrow::Type::INT64:
        return LogicalType::BIGINT;
    case arrow::Type::FLOAT:
        return LogicalType::FLOAT;
    case arrow::Type::DOUBLE:
        return LogicalType::DOUBLE;
    case arrow::Type::STRING:
        return LogicalType::VARCHAR;
    case arrow::Type::BINARY:
        return LogicalType::BLOB;
    case arrow::Type::TIMESTAMP:
        return LogicalType::TIMESTAMP;
    case arrow::Type::DATE32:
    case arrow::Type::DATE64:
        return LogicalType::DATE;
    case arrow::Type::TIME32:
    case arrow::Type::TIME64:
        return LogicalType::TIME;
    case arrow::Type::INTERVAL_MONTH_DAY_NANO:
        return LogicalType::INTERVAL;
    case arrow::Type::DECIMAL128: {
        auto decimal_type = std::static_pointer_cast<arrow::Decimal128Type>(arrow_type);
        int32_t precision = decimal_type->precision();
        int32_t scale = decimal_type->scale();
        return LogicalType::DECIMAL(precision, scale);
    }
    case arrow::Type::DECIMAL256: {
        // BIGNUMERIC precision (76) exceeds DuckDB's DECIMAL max (38); read as VARCHAR.
        return LogicalType::VARCHAR;
    }
    case arrow::Type::LIST: {
        auto list_type = std::static_pointer_cast<arrow::ListType>(arrow_type);
        auto element_type = list_type->value_type();
        return LogicalType::LIST(ArrowTypeToLogicalType(element_type));
    }
    case arrow::Type::STRUCT: {
        auto struct_type = std::static_pointer_cast<arrow::StructType>(arrow_type);
        auto fields = struct_type->fields();

        child_list_t<LogicalType> child_types;
        for (auto &field : fields) {
            child_types.push_back(make_pair(Identifier(field->name()), ArrowTypeToLogicalType(field->type())));
        }
        return LogicalType::STRUCT(std::move(child_types));
    }
    default:
        throw InternalException("Unsupported Arrow type: " + arrow_type->name());
    }
}

std::shared_ptr<arrow::DataType> BigqueryUtils::LogicalTypeToArrowType(const LogicalType &type) {
    switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
        return arrow::boolean();
    case LogicalTypeId::TINYINT:
        return arrow::int8();
    case LogicalTypeId::SMALLINT:
        return arrow::int16();
    case LogicalTypeId::INTEGER:
        return arrow::int32();
    case LogicalTypeId::BIGINT:
        return arrow::int64();

    case LogicalTypeId::UTINYINT:
        return arrow::uint8();
    case LogicalTypeId::USMALLINT:
        return arrow::uint16();
    case LogicalTypeId::UINTEGER:
        return arrow::uint32();
    case LogicalTypeId::UBIGINT:
        return arrow::uint64();

    case LogicalTypeId::FLOAT:
        return arrow::float32(); // FLOAT32 in BQ
    case LogicalTypeId::DOUBLE:
        return arrow::float64();

    case LogicalTypeId::VARCHAR:
        return arrow::utf8(); // STRING/JSON
    case LogicalTypeId::BLOB:
        return arrow::binary(); // BYTES
    case LogicalTypeId::DATE:
        return arrow::date32();
    case LogicalTypeId::TIME:
        return arrow::time64(arrow::TimeUnit::MICRO);
    case LogicalTypeId::TIMESTAMP:
        return arrow::timestamp(arrow::TimeUnit::MICRO);
    case LogicalTypeId::TIMESTAMP_SEC:
        return arrow::timestamp(arrow::TimeUnit::SECOND);
    case LogicalTypeId::TIMESTAMP_MS:
        return arrow::timestamp(arrow::TimeUnit::MILLI);
    case LogicalTypeId::TIMESTAMP_NS:
        throw NotImplementedException("BigQuery does not support nanosecond precision (TIMESTAMP_NS).");
    case LogicalTypeId::INTERVAL:
        return arrow::month_day_nano_interval();
    case LogicalTypeId::DECIMAL: {
        auto prec = DecimalType::GetWidth(type);
        auto scale = DecimalType::GetScale(type);
        if (prec <= 38) {
            return arrow::decimal128(prec, scale);
        }
        // BIGNUMERIC → 256 Bit
        return arrow::decimal256(prec, scale);
    }
    case LogicalTypeId::LIST:
        return arrow::list(LogicalTypeToArrowType(ListType::GetChildType(type)));
    case LogicalTypeId::STRUCT: {
        arrow::FieldVector fields;
        for (idx_t i = 0; i < StructType::GetChildCount(type); ++i) {
            fields.push_back(MakeArrowField(StructType::GetChildName(type, i).GetIdentifierName(),
                                            StructType::GetChildType(type, i)));
        }
        return arrow::struct_(std::move(fields));
    }
    default:
        throw BinderException("LogicalTypeToArrowType: LogicalType '%s' is unsupported", type.ToString());
    }
}

std::shared_ptr<arrow::Field> BigqueryUtils::MakeArrowField(const std::string &name,
                                                            const LogicalType &dtype,
                                                            bool nullable) {
    return arrow::field(name, LogicalTypeToArrowType(dtype), nullable);
}

std::shared_ptr<arrow::Schema> BigqueryUtils::BuildArrowSchema(const ColumnList &cols) {
    arrow::FieldVector fields;
    fields.reserve(cols.LogicalColumnCount());
    for (auto &col : cols.Logical()) {
        auto mapped_bq_type = BigqueryUtils::CastToBigqueryType(col.GetType());
        auto arrow_type = BigqueryUtils::LogicalTypeToArrowType(mapped_bq_type);
        fields.push_back(arrow::field(col.GetName().GetIdentifierName(), std::move(arrow_type), true));
    }
    return arrow::schema(std::move(fields));
}

void BigqueryUtils::GetArrowResultColumns(ClientContext &context,
                                          const ColumnList &source_columns,
                                          vector<Identifier> &names,
                                          vector<LogicalType> &return_types) {
    ArrowSchemaWrapper schema;
    auto status = arrow::ExportSchema(*BuildArrowSchema(source_columns), &schema.arrow_schema);
    if (!status.ok()) {
        throw BinderException("Arrow schema export failed: " + status.ToString());
    }
    ArrowTableSchema arrow_table;
    ArrowTableFunction::PopulateArrowTableSchema(context, arrow_table, schema.arrow_schema);
    names = ToIdentifiers(arrow_table.GetNames());
    return_types = arrow_table.GetTypes();
    if (return_types.empty()) {
        throw BinderException("BigQuery table has no columns");
    }

    idx_t idx = 0;
    for (const auto &col : source_columns.Logical()) {
        const auto &src_type = col.GetType();
        auto &return_type = return_types[idx++];
        // Preserve GEOMETRY types from source_columns, as Arrow schema stores them as VARCHAR
        // For other types, keep the Arrow schema types (they are correct)
        // Lists and records can contain GEOMETRY at any depth.
        if (src_type.id() == LogicalTypeId::GEOMETRY || src_type.id() == LogicalTypeId::LIST ||
            src_type.id() == LogicalTypeId::STRUCT) {
            return_type = src_type;
        }
        // Propagate aliases for all types
        if (src_type.HasAlias() && !src_type.GetAlias().empty() &&
            (!return_type.HasAlias() || return_type.GetAlias().empty())) {
            return_type = return_type.WithAlias(src_type.GetAlias());
        }
    }
}

bool BigqueryUtils::IsValueQuotable(const Value &value) {
    switch (value.type().id()) {
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIMESTAMP:
        return true;
    default:
        return false;
    }
}

string BigqueryUtils::ReplaceQuotes(string &identifier, char to_replace) {
    char replace_with = ' ';
    if (!identifier.empty() && identifier.front() == to_replace) {
        identifier.front() = replace_with;
    }
    if (!identifier.empty() && identifier.back() == to_replace) {
        identifier.back() = replace_with;
    }
    return identifier;
}

string BigqueryUtils::WriteQuotedIdentifier(const string &identifier) {
    return KeywordHelper::WriteQuotedAndEscaped(identifier, '`');
}

LogicalType BigqueryUtils::CastToBigqueryType(const LogicalType &type) {
    switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
        return LogicalType::BOOLEAN;
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
        return LogicalType::BIGINT;
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
        return LogicalType::BIGINT; // BigQuery does not differentiate unsigned types
    case LogicalTypeId::UBIGINT:
        throw NotImplementedException("UBIGINT not supported in BigQuery.");
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
        return LogicalType::DOUBLE;
    case LogicalTypeId::GEOMETRY: {
        LogicalType geography_type = LogicalType(LogicalTypeId::VARCHAR);
        geography_type = geography_type.WithAlias("GEOGRAPHY");
        return geography_type;
    }
    case LogicalTypeId::BLOB:
        return type;
    case LogicalTypeId::DATE:
        return LogicalType::DATE;
    case LogicalTypeId::DECIMAL:
        return type;
    case LogicalTypeId::TIME:
        return LogicalType::TIME;
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_TZ:
        return LogicalType::TIMESTAMP;
    case LogicalTypeId::TIMESTAMP_NS:
        throw NotImplementedException("TIMESTAMP with Nano Seconds not supported in BigQuery.");
    case LogicalTypeId::INTERVAL:
        return LogicalType::INTERVAL;
    case LogicalTypeId::VARCHAR: {
        LogicalType result = LogicalType::VARCHAR;
        if (type.HasAlias()) {
            result = result.WithAlias(type.GetAlias());
        }
        return result;
    }
    case LogicalTypeId::UUID:
        return LogicalType::VARCHAR;
    case LogicalTypeId::LIST:
        return LogicalType::LIST(CastToBigqueryType(ListType::GetChildType(type)));
    case LogicalTypeId::ARRAY:
        return LogicalType::LIST(CastToBigqueryType(ArrayType::GetChildType(type)));
    case LogicalTypeId::STRUCT: {
        child_list_t<LogicalType> child_types;
        for (idx_t i = 0; i < StructType::GetChildCount(type); i++) {
            auto child_name = StructType::GetChildName(type, i);
            auto child_type = StructType::GetChildType(type, i);
            child_types.push_back(make_pair(Identifier(child_name), CastToBigqueryType(child_type)));
        }
        return LogicalType::STRUCT(std::move(child_types));
    }
    case LogicalTypeId::MAP:
        return LogicalType::STRUCT({{"key", CastToBigqueryType(MapType::KeyType(type))},
                                    {"value", CastToBigqueryType(MapType::ValueType(type))}});
    default:
        return LogicalType::VARCHAR;
    }
}

bool BigqueryUtils::IsGeographyType(const LogicalType &type) {
    return type.id() == LogicalTypeId::VARCHAR && type.HasAlias() && type.GetAlias() == "GEOGRAPHY";
}

bool BigqueryUtils::IsGeometryType(const LogicalType &type) {
    return type.id() == LogicalTypeId::GEOMETRY;
}

google::protobuf::FieldDescriptorProto::Type BigqueryUtils::LogicalTypeToProtoType(const LogicalType &type) {
    switch (type.id()) {
    case LogicalTypeId::GEOMETRY:
        return google::protobuf::FieldDescriptorProto::TYPE_STRING;
    case LogicalTypeId::BLOB:
        return google::protobuf::FieldDescriptorProto::TYPE_BYTES;
    case LogicalTypeId::BIT:
        return google::protobuf::FieldDescriptorProto::TYPE_BOOL;
    case LogicalTypeId::BOOLEAN:
        return google::protobuf::FieldDescriptorProto::TYPE_BOOL;
    case LogicalTypeId::TINYINT:
        return google::protobuf::FieldDescriptorProto::TYPE_INT32;
    case LogicalTypeId::SMALLINT:
        return google::protobuf::FieldDescriptorProto::TYPE_INT32;
    case LogicalTypeId::INTEGER:
        return google::protobuf::FieldDescriptorProto::TYPE_INT32;
    case LogicalTypeId::BIGINT:
        return google::protobuf::FieldDescriptorProto::TYPE_INT64;
    case LogicalTypeId::HUGEINT:
        throw NotImplementedException("HUGEINT not supported in BigQuery.");
        // return google::protobuf::FieldDescriptorProto::TYPE_STRING;
    case LogicalTypeId::UTINYINT:
        return google::protobuf::FieldDescriptorProto::TYPE_UINT32;
    case LogicalTypeId::USMALLINT:
        return google::protobuf::FieldDescriptorProto::TYPE_UINT32;
    case LogicalTypeId::UINTEGER:
        return google::protobuf::FieldDescriptorProto::TYPE_UINT32;
    case LogicalTypeId::UBIGINT:
        throw NotImplementedException("UBIGINT not supported in BigQuery.");
    case LogicalTypeId::UHUGEINT:
        throw NotImplementedException("UHUGEINT not supported in BigQuery.");
    case LogicalTypeId::FLOAT:
        return google::protobuf::FieldDescriptorProto::TYPE_FLOAT;
    case LogicalTypeId::DOUBLE:
        return google::protobuf::FieldDescriptorProto::TYPE_DOUBLE;
    case LogicalTypeId::DECIMAL:
        return google::protobuf::FieldDescriptorProto::TYPE_STRING;
    case LogicalTypeId::DATE:
        return google::protobuf::FieldDescriptorProto::TYPE_INT32;
    case LogicalTypeId::TIME:
        return google::protobuf::FieldDescriptorProto::TYPE_STRING;
    case LogicalTypeId::TIME_TZ:
        throw NotImplementedException("TIME WITH TIME ZONE not supported in BigQuery.");
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
        return google::protobuf::FieldDescriptorProto::TYPE_INT64;
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
        throw NotImplementedException("TIMESTAMP WITH TIME ZONE not supported in BigQuery.");
    case LogicalTypeId::INTERVAL:
        return google::protobuf::FieldDescriptorProto::TYPE_STRING;
    case LogicalTypeId::VARCHAR:
        return google::protobuf::FieldDescriptorProto::TYPE_STRING;
    case LogicalTypeId::UUID:
        return google::protobuf::FieldDescriptorProto::TYPE_STRING;
    case LogicalTypeId::STRUCT:
        return google::protobuf::FieldDescriptorProto::TYPE_MESSAGE;
    case LogicalTypeId::MAP:
        return google::protobuf::FieldDescriptorProto::TYPE_MESSAGE;
    case LogicalTypeId::LIST:
        return LogicalTypeToProtoType(ListType::GetChildType(type));
    case LogicalTypeId::ARRAY:
        return LogicalTypeToProtoType(ArrayType::GetChildType(type));
    default:
        throw InternalException("Proto: Unsupported type: " + type.ToString());
    }
}

LogicalType BigqueryUtils::BigquerySQLToLogicalType(const string &type) {
    LogicalType result;

    if (type == "STRING" || type.rfind("STRING(", 0) == 0) {
        result = LogicalType::VARCHAR;
    } else if (type == "JSON") {
        result = LogicalType::VARCHAR;
    } else if (type == "BYTES" || type.rfind("BYTES(", 0) == 0) {
        result = LogicalType::BLOB;
    } else if (type == "INTEGER" || type == "INT64") {
        result = LogicalType::BIGINT;
    } else if (type == "FLOAT" || type == "FLOAT64") {
        result = LogicalType::DOUBLE;
    } else if (type == "BOOLEAN" || type == "BOOL") {
        result = LogicalType::BOOLEAN;
    } else if (type == "DATE") {
        result = LogicalType::DATE;
    } else if (type == "TIME") {
        result = LogicalType::TIME;
    } else if (type == "DATETIME" || type == "TIMESTAMP") {
        result = LogicalType::TIMESTAMP;
    } else if (type == "INTERVAL") {
        result = LogicalType::INTERVAL;
    } else if (type == "NUMERIC" || type.rfind("NUMERIC(", 0) == 0) {
        result = BigqueryUtils::BigqueryNumericSQLToLogicalType(type);
    } else if (type == "BIGNUMERIC" || type.rfind("BIGNUMERIC(", 0) == 0) {
        result = BigqueryUtils::BigqueryNumericSQLToLogicalType(type);
    } else if (type == "GEOGRAPHY") {
        result = LogicalType::GEOMETRY("OGC:CRS84");
    } else if (type.find("ARRAY<") == 0) {
        string array_sub_type = type.substr(6, type.size() - 7);
        LogicalType element_logical_type = BigquerySQLToLogicalType(array_sub_type);
        result = LogicalType::LIST(element_logical_type);
    } else if (type.find("STRUCT<") == 0) {
        string struct_sub_type = type.substr(7, type.size() - 8);

        child_list_t<LogicalType> struct_types;
        vector<string> fields = SplitStructFields(struct_sub_type);
        for (const auto &field : fields) {
            size_t pos_space = field.find(' ');
            if (pos_space == std::string::npos) {
                throw BinderException("Invalid field in STRUCT type: " + field);
            }

            string field_name = field.substr(0, pos_space);
            string field_type = field.substr(pos_space + 1);
            LogicalType field_logical_type = BigquerySQLToLogicalType(field_type);
            struct_types.push_back(make_pair(Identifier(field_name), field_logical_type));
        }

        result = LogicalType::STRUCT(std::move(struct_types));
    } else {
        throw BinderException("Unknown BigQuery Type: " + type);
    }

    return result;
}

LogicalType BigqueryUtils::BigqueryNumericSQLToLogicalType(const string &type) {
    auto precision_and_scale = BigqueryUtils::ParseNumericPrecisionAndScale(type);
    auto precision = precision_and_scale.first;
    auto scale = precision_and_scale.second;

    if (type == "BIGNUMERIC" || type.rfind("BIGNUMERIC(", 0) == 0) {
        // BIGNUMERIC precision (76) exceeds DuckDB's DECIMAL max (38); read as VARCHAR.
        return LogicalType::VARCHAR;
    }
    if (precision < 1 || precision > DUCKDB_DECIMAL_PRECISION_MAX) {
        throw BigqueryTypeException::UnsupportedPrecision(precision, type);
    }
    if (scale < 0 || scale > DUCKDB_DECIMAL_SCALE_MAX) {
        throw BigqueryTypeException::UnsupportedScale(scale, type);
    }

    return LogicalType::DECIMAL(precision_and_scale.first, precision_and_scale.second);
}

string BigqueryUtils::LogicalTypeToBigquerySQL(const LogicalType &type) {
    switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
        return "BOOL";
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
        return "INT64";
    case LogicalTypeId::HUGEINT:
        throw NotImplementedException("HUGEINT not supported in BigQuery.");
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
        return "INT64"; // BigQuery does not differentiate unsigned types
    case LogicalTypeId::UBIGINT:
        throw NotImplementedException("UBIGINT not supported in BigQuery.");
    case LogicalTypeId::UHUGEINT:
        throw NotImplementedException("UHUGEINT not supported in BigQuery.");
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
        return "FLOAT64";
    case LogicalTypeId::GEOMETRY:
        return "GEOGRAPHY";
    case LogicalTypeId::BLOB:
        return "BYTES";
    case LogicalTypeId::DATE:
        return "DATE";
    case LogicalTypeId::DECIMAL:
        return "NUMERIC";
    case LogicalTypeId::TIME:
        return "TIME";
    case LogicalTypeId::TIMESTAMP:
        return "TIMESTAMP";
    case LogicalTypeId::TIMESTAMP_TZ:
        throw NotImplementedException("TIMESTAMP WITH TIME ZONE not supported in BigQuery.");
    case LogicalTypeId::TIMESTAMP_SEC:
        return "TIMESTAMP";
    case LogicalTypeId::TIMESTAMP_MS:
        return "TIMESTAMP";
    case LogicalTypeId::TIMESTAMP_NS:
        throw NotImplementedException("TIMESTAMP_NS not supported in BigQuery.");
    case LogicalTypeId::INTERVAL:
        return "INTERVAL";
    case LogicalTypeId::VARCHAR:
        if (BigqueryUtils::IsGeographyType(type)) {
            return "GEOGRAPHY";
        }
        return "STRING";
    case LogicalTypeId::UUID:
        return "STRING";
    case LogicalTypeId::LIST: {
        auto child_type = ListType::GetChildType(type);
        if (child_type.id() == LogicalTypeId::LIST || child_type.id() == LogicalTypeId::ARRAY) {
            throw BinderException("Nested lists or arrays are not supported in BigQuery.");
        }
        return "ARRAY<" + LogicalTypeToBigquerySQL(child_type) + ">";
    }
    case LogicalTypeId::ARRAY: {
        auto child_type = ArrayType::GetChildType(type);
        if (child_type.id() == LogicalTypeId::LIST || child_type.id() == LogicalTypeId::ARRAY) {
            throw BinderException("Nested lists or arrays are not supported in BigQuery.");
        }
        return "ARRAY<" + LogicalTypeToBigquerySQL(child_type) + ">";
    }
    case LogicalTypeId::STRUCT: {
        string struct_string = "STRUCT<";
        for (size_t i = 0; i < StructType::GetChildCount(type); i++) {
            auto child_name = StructType::GetChildName(type, i);
            auto child_type = StructType::GetChildType(type, i);
            if (i > 0) {
                struct_string += ", ";
            }
            struct_string += child_name + " " + LogicalTypeToBigquerySQL(child_type);
        }
        struct_string += ">";
        return struct_string;
    }
    // case LogicalTypeId::MAP: {
    // }
    default:
        throw NotImplementedException("Type not supported in BigQuery: " + type.ToString());
    }
}

std::string BigqueryUtils::IntervalToBigqueryIntervalString(const interval_t &interval) {
    int years = interval.months / 12;
    int months = interval.months % 12;
    int days = interval.days;
    int hours = interval.micros / 3600000000;
    int remaining_micros = interval.micros % 3600000000;
    int minutes = remaining_micros / 60000000;
    int seconds = (remaining_micros % 60000000) / 1000000;

    return std::to_string(years) + "-" + std::to_string(months) + " " + std::to_string(days) + " " +
           std::to_string(hours) + ":" + std::to_string(minutes) + ":" + std::to_string(seconds) + "." +
           std::to_string(remaining_micros % 1000000);
}

const string BigqueryTableRef::TableString() const {
    return BigqueryUtils::FormatTableString(project_id, dataset_id, table_id);
}

const string BigqueryTableRef::TableStringSimple() const {
    return BigqueryUtils::FormatTableStringSimple(project_id, dataset_id, table_id);
}

vector<string> BigqueryUtils::SplitStructFields(const string &struct_field_str) {
    vector<string> fields;
    size_t start = 0;
    int bracket_depth = 0;

    for (size_t i = 0; i < struct_field_str.size(); i++) {
        if (struct_field_str[i] == '<') {
            bracket_depth++;
        } else if (struct_field_str[i] == '>') {
            bracket_depth--;
        } else if (struct_field_str[i] == ',' && bracket_depth == 0) {
            fields.push_back(struct_field_str.substr(start, i - start));
            start = i + 2;
        }
    }

    fields.push_back(struct_field_str.substr(start));
    return fields;
}

string BigqueryUtils::StructRemoveWhitespaces(const string &struct_str) {
    string result;
    for (size_t i = 0; i < struct_str.size(); i++) {
        if (struct_str[i] != ' ') {
            result += struct_str[i];
        }
    }
    return result;
}

string BigqueryUtils::DecimalToString(const hugeint_t &value, const LogicalType &type) {
    if (type.id() != LogicalTypeId::DECIMAL) {
        throw BinderException("Type is not a DECIMAL type.");
    }

    string decimal_str = Hugeint::ToString(value);
    auto scale = DecimalType::GetScale(type);
    if (scale > 0) {
        if (decimal_str.length() <= static_cast<size_t>(scale)) {
            // Add leading zeros if necessary
            decimal_str = string(scale - decimal_str.length(), '0') + decimal_str;
        }
        decimal_str.insert(decimal_str.length() - scale, ".");
    }
    return decimal_str;
}

pair<int, int> BigqueryUtils::ParseNumericPrecisionAndScale(const string &type) {
    std::regex base_pattern(R"(NUMERIC|BIGNUMERIC)");
    std::regex precision_only_pattern(R"((NUMERIC|BIGNUMERIC)\((\d+)\))");
    std::regex full_numeric_pattern(R"((NUMERIC|BIGNUMERIC)\((\d+),\s*(\d+)\))");

    std::smatch match;
    if (std::regex_match(type, match, full_numeric_pattern)) {
        int precision = std::stoi(match[2]);
        int scale = std::stoi(match[3]);
        return {precision, scale};
    } else if (std::regex_match(type, match, precision_only_pattern)) {
        int precision = std::stoi(match[2]);
        int scale = (match[1].str() == "NUMERIC") ? BQ_NUMERIC_SCALE_DEFAULT : BQ_BIGNUMERIC_SCALE_DEFAULT;
        return {precision, scale};
    } else if (std::regex_match(type, match, base_pattern)) {
        if (type == "NUMERIC") {
            return {BQ_NUMERIC_PRECISION_DEFAULT, BQ_NUMERIC_SCALE_DEFAULT};
        } else {
            return {BQ_BIGNUMERIC_PRECISION_DEFAULT, BQ_BIGNUMERIC_SCALE_DEFAULT};
        }
    }

    throw std::invalid_argument("Invalid NUMERIC/BIGNUMERIC type format: " + type);
}

Value BigqueryUtils::ParseBigQueryInterval(const string &str) {
    int32_t years = 0, months_part = 0, days = 0, hours = 0, minutes = 0, seconds = 0, micros = 0;
    // Format: "Y-M D H:Min:S" or "Y-M D H:Min:S.F"
    auto dash_pos = str.find('-');
    if (dash_pos == string::npos) {
        throw InvalidInputException("Cannot parse BigQuery INTERVAL: %s", str);
    }
    years = std::stoi(str.substr(0, dash_pos));

    auto space1 = str.find(' ', dash_pos);
    if (space1 == string::npos) {
        throw InvalidInputException("Cannot parse BigQuery INTERVAL: %s", str);
    }
    months_part = std::stoi(str.substr(dash_pos + 1, space1 - dash_pos - 1));

    auto space2 = str.find(' ', space1 + 1);
    if (space2 == string::npos) {
        throw InvalidInputException("Cannot parse BigQuery INTERVAL: %s", str);
    }
    days = std::stoi(str.substr(space1 + 1, space2 - space1 - 1));

    // Parse H:M:S[.F]
    auto colon1 = str.find(':', space2);
    auto colon2 = str.find(':', colon1 + 1);
    if (colon1 == string::npos || colon2 == string::npos) {
        throw InvalidInputException("Cannot parse BigQuery INTERVAL: %s", str);
    }
    hours = std::stoi(str.substr(space2 + 1, colon1 - space2 - 1));
    minutes = std::stoi(str.substr(colon1 + 1, colon2 - colon1 - 1));

    auto dot_pos = str.find('.', colon2);
    if (dot_pos != string::npos) {
        seconds = std::stoi(str.substr(colon2 + 1, dot_pos - colon2 - 1));
        auto frac_str = str.substr(dot_pos + 1);
        // Pad or truncate to 6 digits for microseconds
        while (frac_str.size() < 6)
            frac_str += '0';
        micros = std::stoi(frac_str.substr(0, 6));
    } else {
        seconds = std::stoi(str.substr(colon2 + 1));
    }

    int32_t total_months = years * 12 + months_part;
    int64_t total_micros =
        (static_cast<int64_t>(hours) * 3600 + static_cast<int64_t>(minutes) * 60 + static_cast<int64_t>(seconds)) *
            1000000 +
        micros;
    return Value::INTERVAL(interval_t{total_months, days, total_micros});
}

string BigqueryUtils::Base64Decode(const string &encoded) {
    static const string base64_chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    string decoded;
    uint32_t val = 0;
    int32_t valb = -8;
    for (char c : encoded) {
        if (c == '=' || c == '\n' || c == '\r') break;
        auto pos = base64_chars.find(c);
        if (pos == string::npos) continue;
        val = (val << 6U) + static_cast<uint32_t>(pos);
        valb += 6;
        if (valb >= 0) {
            decoded.push_back(static_cast<char>((val >> static_cast<uint32_t>(valb)) & 0xFFU));
            valb -= 8;
        }
    }
    return decoded;
}

static const google::protobuf::Value &RequireRestField(const google::protobuf::Struct &record, const char *key) {
    auto field = record.fields().find(key);
    if (field == record.fields().end()) {
        throw InvalidInputException("BigQuery REST row is missing '%s'", key);
    }
    return field->second;
}

static const google::protobuf::ListValue &RequireRestFields(const google::protobuf::Struct &record,
                                                            idx_t expected_count) {
    const auto &fields = RequireRestField(record, "f");
    if (fields.kind_case() != google::protobuf::Value::kListValue ||
        static_cast<idx_t>(fields.list_value().values_size()) != expected_count) {
        throw InvalidInputException("BigQuery REST row has an invalid field list, expected %llu fields",
                                    expected_count);
    }
    return fields.list_value();
}

Value BigqueryUtils::RestValueToValue(const google::protobuf::Value &val, const LogicalType &type) {
    if (val.kind_case() == google::protobuf::Value::kNullValue) {
        return Value(type);
    }

    switch (type.id()) {
    case LogicalTypeId::STRUCT: {
        // BigQuery REST: {"f": [{"v": val1}, {"v": val2}, ...]}
        auto &child_types = StructType::GetChildTypes(type);
        const auto &fields = RequireRestFields(val.struct_value(), child_types.size());
        child_list_t<Value> children;
        for (idx_t i = 0; i < child_types.size(); i++) {
            auto &field_val = RequireRestField(fields.values(static_cast<int>(i)).struct_value(), "v");
            children.emplace_back(child_types[i].first, RestValueToValue(field_val, child_types[i].second));
        }
        return Value::STRUCT(std::move(children));
    }
    case LogicalTypeId::LIST: {
        // BigQuery REST: array elements as a list of {"v": elem} structs
        auto &child_type = ListType::GetChildType(type);
        if (val.kind_case() != google::protobuf::Value::kListValue) {
            throw InvalidInputException("BigQuery REST array value is missing its element list");
        }
        auto &list_values = val.list_value().values();
        vector<Value> children;
        for (int i = 0; i < list_values.size(); i++) {
            auto &elem = RequireRestField(list_values[i].struct_value(), "v");
            children.emplace_back(RestValueToValue(elem, child_type));
        }
        return Value::LIST(child_type, std::move(children));
    }
    case LogicalTypeId::MAP:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::UNION: {
        throw NotImplementedException("REST API path (use_rest_api=true) does not support %s columns. "
                                      "Remove use_rest_api to use the Storage API path instead.",
                                      LogicalTypeIdToString(type.id()));
    }
    default:
        break;
    }

    // All remaining types are scalar — BigQuery REST returns them as strings
    auto str = val.string_value();

    switch (type.id()) {
    case LogicalTypeId::VARCHAR:
        return Value(str);
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ: {
        // Default response formats:
        // BigQuery REST API returns TIMESTAMP as epoch seconds (fractional)
        // but DATETIME as ISO string "YYYY-MM-DDTHH:MM:SS[.SSSSSS]".
        // Query requests select integer microseconds for TIMESTAMP precision.
        if (str.size() >= 10 && str[4] == '-' && str[7] == '-') {
            return Value(str).DefaultCastAs(type);
        }
        int64_t micros = 0;
        auto parsed = std::from_chars(str.data(), str.data() + str.size(), micros);
        constexpr int64_t MIN_TIMESTAMP_MICROS = -62135596800000000LL;
        constexpr int64_t MAX_TIMESTAMP_MICROS = 253402300799999999LL;
        if (parsed.ec != std::errc() || parsed.ptr != str.data() + str.size() || micros < MIN_TIMESTAMP_MICROS ||
            micros > MAX_TIMESTAMP_MICROS) {
            throw ConversionException("Invalid BigQuery REST timestamp '%s': expected integer microseconds "
                                      "between 0001-01-01 and 9999-12-31",
                                      str);
        }
        auto timestamp = Timestamp::FromEpochMicroSeconds(micros);
        if (type.id() == LogicalTypeId::TIMESTAMP_TZ) {
            return Value::TIMESTAMPTZ(timestamp_tz_t(timestamp.value));
        }
        return Value::TIMESTAMP(timestamp);
    }
    case LogicalTypeId::BLOB: {
        // BigQuery REST API returns BYTES as base64-encoded strings
        auto decoded = Base64Decode(str);
        return Value::BLOB(decoded);
    }
    case LogicalTypeId::INTERVAL:
        return ParseBigQueryInterval(str);
    default:
        // Handles BOOLEAN, INTEGER, FLOAT, DATE, TIME, NUMERIC,
        // GEOGRAPHY (WKT string → GEOMETRY), and other scalar types.
        return Value(str).DefaultCastAs(type);
    }
}

void BigqueryUtils::FillChunkFromRestRows(const google::protobuf::RepeatedPtrField<::google::protobuf::Struct> &rows,
                                          idx_t start_row,
                                          idx_t count,
                                          const vector<LogicalType> &types,
                                          DataChunk &output,
                                          const vector<idx_t> &positions,
                                          const vector<LogicalType> &source_types) {

    idx_t actual_count = MinValue<idx_t>(count, static_cast<idx_t>(rows.size()) - start_row);
    output.SetChildCardinality(actual_count);
    for (idx_t row_idx = 0; row_idx < actual_count; row_idx++) {
        auto &row = rows[static_cast<int>(start_row + row_idx)];
        const auto &fields = RequireRestFields(row, source_types.empty() ? types.size() : source_types.size());

        for (idx_t col_idx = 0; col_idx < types.size(); col_idx++) {
            auto position = positions.empty() ? col_idx : positions[col_idx];
            const auto &field_val = RequireRestField(fields.values(static_cast<int>(position)).struct_value(), "v");
            const auto &source_type = source_types.empty() ? types[col_idx] : source_types[position];
            auto value = RestValueToValue(field_val, source_type);
            if (source_type != types[col_idx]) {
                auto converted = value.DefaultCastAs(types[col_idx]);
                if (source_type.id() == LogicalTypeId::DECIMAL && types[col_idx].id() == LogicalTypeId::DECIMAL &&
                    !Value::NotDistinctFrom(value, converted.DefaultCastAs(source_type))) {
                    throw ConversionException("BigQuery REST decimal value would lose precision converting %s to %s",
                                              source_type.ToString(),
                                              types[col_idx].ToString());
                }
                value = std::move(converted);
            }
            output.data[col_idx].SetValue(row_idx, value);
        }
    }
    output.CheckCardinality(actual_count);
}

BigQueryCommonParameters BigQueryCommonParameters::ParseFromNamedParameters(
    const named_argument_map_t &named_parameters) {

    BigQueryCommonParameters params;
    params.timeout_ms = BigqueryUtils::ParseTimeoutMsParameter(named_parameters);
    for (auto &kv : named_parameters) {
        auto loption = StringUtil::Lower(kv.first.GetIdentifierName());

        if (loption == "billing_project") {
            params.billing_project = kv.second.GetValue<string>();
        } else if (loption == "api_endpoint") {
            params.api_endpoint = kv.second.GetValue<string>();
        } else if (loption == "grpc_endpoint") {
            params.grpc_endpoint = kv.second.GetValue<string>();
        } else if (loption == "filter") {
            params.filter = kv.second.GetValue<string>();
        } else if (loption == "dry_run") {
            params.dry_run = BooleanValue::Get(kv.second);
        } else if (loption == "use_rest_api") {
            params.use_rest_api = BooleanValue::Get(kv.second);
        }
        // otherwise, ignore
    }
    return params;
}

std::map<string, string> BigqueryUtils::ParseOptionalLabelsParameter(const named_argument_map_t &named_parameters) {
    auto entry = named_parameters.find("labels");
    if (entry == named_parameters.end() || entry->second.IsNull()) {
        return {};
    }

    const auto &labels_value = entry->second;
    if (labels_value.type().id() != LogicalTypeId::MAP ||
        MapType::KeyType(labels_value.type()).id() != LogicalTypeId::VARCHAR ||
        MapType::ValueType(labels_value.type()).id() != LogicalTypeId::VARCHAR) {
        throw BinderException("Parameter 'labels' must be MAP(VARCHAR, VARCHAR)");
    }

    std::map<string, string> labels;
    for (const auto &entry_value : MapValue::GetChildren(labels_value)) {
        if (entry_value.IsNull()) {
            throw BinderException("Null entries are not allowed in parameter 'labels'");
        }
        const auto &children = StructValue::GetChildren(entry_value);
        D_ASSERT(children.size() == 2);
        const auto &key = children[0];
        const auto &value = children[1];
        if (key.IsNull()) {
            throw BinderException("Null label keys are not allowed in parameter 'labels'");
        }
        if (value.IsNull()) {
            throw BinderException("Null label values are not allowed in parameter 'labels'");
        }
        labels[key.GetValue<string>()] = value.GetValue<string>();
    }
    return labels;
}

std::optional<int> BigqueryUtils::ParseTimeoutMsParameter(const named_argument_map_t &named_parameters) {
    auto entry = named_parameters.find("timeout_ms");
    if (entry == named_parameters.end() || entry->second.IsNull()) {
        return std::nullopt;
    }

    auto value = entry->second.GetValue<int64_t>();
    if (value < 0) {
        throw InvalidInputException("Timeout must be non-negative");
    }
    if (value > std::numeric_limits<int>::max()) {
        throw InvalidInputException("Timeout must fit in a 32-bit integer");
    }
    return static_cast<int>(value);
}


} // namespace bigquery
} // namespace duckdb

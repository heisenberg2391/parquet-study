#include "compact_reader.hpp"

#include <array>
#include <fstream>
#include <iostream>
#include <optional>
#include <vector>

namespace {

constexpr std::uint32_t max_footer_size = 32 * 1024 * 1024;

struct FileFooter {
    std::string bytes;
    std::streamoff file_size;
};

FileFooter read_footer(const char* path) {
    std::ifstream file(path, std::ios::binary | std::ios::ate);
    if (!file) {
        throw std::runtime_error("Unable to open file");
    }
    const auto size = static_cast<std::streamoff>(file.tellg());
    if (size < 12) {
        throw std::runtime_error("File too small for a Parquet footer");
    }

    // A normal file ends with a 4-byte little-endian footer length and PAR1.
    std::array<char, 8> trailer{};
    file.seekg(size - static_cast<std::streamoff>(trailer.size()));
    file.read(trailer.data(), trailer.size());
    const std::string_view end_magic(trailer.data() + 4, 4);
    if (file && end_magic == "PARE") {
        throw std::runtime_error("Encrypted Parquet footers are unsupported");
    }
    if (!file || end_magic != "PAR1") {
        throw std::runtime_error("Missing Parquet trailer magic (PAR1)");
    }

    std::uint32_t footer_size = 0;
    for (unsigned i = 0; i < 4; ++i) {
        footer_size |= static_cast<std::uint32_t>(
            static_cast<unsigned char>(trailer[i])) << (8 * i);
    }
    if (footer_size == 0 || footer_size > max_footer_size || footer_size > size - 12) {
        throw std::runtime_error("Invalid footer length or footer exceeds 32 MiB");
    }

    std::array<char, 4> header{};
    file.seekg(0);
    file.read(header.data(), header.size());
    if (!file || std::string_view(header.data(), header.size()) != "PAR1") {
        throw std::runtime_error("Missing Parquet header magic (PAR1)");
    }

    FileFooter footer{std::string(footer_size, '\0'), size};
    file.seekg(size - 8 - footer_size);
    file.read(footer.bytes.data(), footer.bytes.size());
    if (!file) {
        throw std::runtime_error("Unable to read complete footer");
    }
    return footer;
}

void expect(CompactType actual, CompactType expected) {
    if (actual != expected) {
        throw std::runtime_error("Unexpected type for a known Parquet footer field");
    }
}

CompactList struct_list(CompactReader& reader, CompactType field_type) {
    expect(field_type, CompactType::list);
    const auto list = reader.list();
    expect(list.element_type, CompactType::structure);
    return list;
}

struct SchemaElement {
    std::string_view name;
    std::size_t children;
};

SchemaElement read_element(CompactReader& reader, std::size_t remaining_elements) {
    std::optional<std::string_view> name;
    std::size_t children = 0;
    int previous_id = 0;
    for (auto field = reader.field(previous_id); field.type != CompactType::stop;
         field = reader.field(previous_id)) {
        if (field.id == 4) {
            expect(field.type, CompactType::binary);
            name = reader.binary();
        } else if (field.id == 5) {
            expect(field.type, CompactType::i32);
            const auto count = reader.integer(field.type);
            if (count < 0 || static_cast<std::uint64_t>(count) > remaining_elements) {
                throw std::runtime_error("Invalid schema child count");
            }
            children = static_cast<std::size_t>(count);
        } else {
            reader.skip(field.type);
        }
    }
    if (!name) {
        throw std::runtime_error("Schema element has no name");
    }
    return {*name, children};
}

std::vector<std::string_view> read_root_columns(CompactReader& reader, CompactType type) {
    const auto count = struct_list(reader, type).size;
    if (count == 0) {
        throw std::runtime_error("Parquet schema has no root element");
    }
    const auto root = read_element(reader, count - 1);
    std::vector<std::size_t> pending_children{root.children};
    std::vector<std::string_view> columns;
    for (std::size_t i = 1; i < count; ++i) {
        while (!pending_children.empty() && pending_children.back() == 0) {
            pending_children.pop_back();
        }
        if (pending_children.empty()) {
            throw std::runtime_error("Parquet schema has extra elements");
        }
        const auto element = read_element(reader, count - i - 1);
        if (pending_children.size() == 1) {
            columns.push_back(element.name);
        }
        --pending_children.back();
        if (element.children != 0) {
            pending_children.push_back(element.children);
        }
    }
    for (const auto pending : pending_children) {
        if (pending != 0) {
            throw std::runtime_error("Parquet schema is missing child elements");
        }
    }
    return columns;
}

struct GeoEntry {
    bool present = false;
    std::optional<std::string_view> value;
};

GeoEntry read_geo_entry(CompactReader& reader, CompactType type) {
    GeoEntry geo;
    const auto count = struct_list(reader, type).size;
    for (std::size_t i = 0; i < count; ++i) {
        std::optional<std::string_view> key;
        std::optional<std::string_view> value;
        int previous_id = 0;
        for (auto field = reader.field(previous_id); field.type != CompactType::stop;
             field = reader.field(previous_id)) {
            if (field.id == 1 || field.id == 2) {
                expect(field.type, CompactType::binary);
                if (field.id == 1) {
                    key = reader.binary();
                } else {
                    value = reader.binary();
                }
            } else {
                reader.skip(field.type);
            }
        }
        if (key == "geo") {
            if (geo.present) {
                throw std::runtime_error("Duplicate geo footer key");
            }
            geo = {true, value};
        }
    }
    return geo;
}

struct Metadata {
    std::optional<std::int64_t> parquet_version;
    std::optional<std::int64_t> rows;
    std::optional<std::size_t> row_groups;
    std::optional<std::vector<std::string_view>> columns;
    std::optional<std::string_view> writer;
    GeoEntry geo;
};

Metadata extract_metadata(std::string_view bytes) {
    CompactReader reader(bytes);
    Metadata metadata;
    int previous_id = 0;
    for (auto field = reader.field(previous_id); field.type != CompactType::stop;
         field = reader.field(previous_id)) {
        // FileMetaData field IDs are defined by Apache Parquet.
        switch (field.id) {
            case 1:
                expect(field.type, CompactType::i32);
                metadata.parquet_version = reader.integer(field.type);
                break;
            case 2:
                metadata.columns = read_root_columns(reader, field.type);
                break;
            case 3:
                expect(field.type, CompactType::i64);
                metadata.rows = reader.integer(field.type);
                break;
            case 4: {
                const auto [element_type, count] = struct_list(reader, field.type);
                metadata.row_groups = count;
                for (std::size_t i = 0; i < count; ++i) {
                    reader.skip(element_type);  // Skip the serialized row-group metadata.
                }
                break;
            }
            case 5:
                metadata.geo = read_geo_entry(reader, field.type);
                break;
            case 6:
                expect(field.type, CompactType::binary);
                metadata.writer = reader.binary();
                break;
            case 8:
                throw std::runtime_error("Encrypted Parquet files are unsupported");
            default:
                reader.skip(field.type);
        }
    }
    if (!metadata.parquet_version || !metadata.columns || !metadata.rows ||
        !metadata.row_groups || *metadata.rows < 0 || !reader.empty()) {
        throw std::runtime_error("Incomplete or invalid Parquet file metadata");
    }
    return metadata;
}

// Hex keeps the worker's JSON valid even when a footer contains non-UTF-8 bytes.
void print_hex(std::optional<std::string_view> value) {
    if (!value) {
        std::cout << "null";
        return;
    }
    constexpr char digits[] = "0123456789abcdef";
    std::cout << '"';
    for (const unsigned char byte : *value) {
        std::cout << digits[byte >> 4] << digits[byte & 0x0f];
    }
    std::cout << '"';
}

void print_metadata(const FileFooter& footer, const Metadata& metadata) {
    std::cout << "{\"file_bytes\":" << footer.file_size
              << ",\"parquet_version\":" << *metadata.parquet_version
              << ",\"rows\":" << *metadata.rows
              << ",\"row_groups\":" << *metadata.row_groups << ",\"columns_hex\":[";
    for (std::size_t i = 0; i < metadata.columns->size(); ++i) {
        if (i != 0) {
            std::cout << ',';
        }
        print_hex((*metadata.columns)[i]);
    }
    std::cout << "],\"writer_hex\":";
    print_hex(metadata.writer);
    std::cout << ",\"geo_present\":" << (metadata.geo.present ? "true" : "false")
              << ",\"geo_hex\":";
    print_hex(metadata.geo.value);
    std::cout << "}\n";
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "Usage: parquet_footer FILE\n";
        return 2;
    }
    try {
        const auto footer = read_footer(argv[1]);
        const auto metadata = extract_metadata(footer.bytes);
        print_metadata(footer, metadata);
    } catch (const std::exception& error) {
        std::cerr << "Parquet footer: " << error.what() << '\n';
        return 1;
    }
}

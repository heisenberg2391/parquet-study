#pragma once

#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

// The Parquet footer stores fields using the Thrift Compact Protocol.
enum class CompactType : std::uint8_t {
    stop = 0, boolean_true = 1, boolean_false = 2, byte = 3,
    i16 = 4, i32 = 5, i64 = 6, double_number = 7, binary = 8,
    list = 9, set = 10, map = 11, structure = 12, uuid = 13,
};

struct CompactField {
    CompactType type;
    int id;
};

struct CompactList {
    CompactType element_type;
    std::size_t size;
};

class CompactReader {
public:
    explicit CompactReader(std::string_view bytes) : bytes_(bytes) {}

    bool empty() const { return bytes_.empty(); }

    CompactField field(int& previous_id) {
        const auto header = take_byte();
        if (header == 0) {
            return {CompactType::stop, 0};
        }
        const auto type = value_type(header & 0x0f);
        const int delta = header >> 4;
        const auto id = delta == 0 ? integer(CompactType::i16) : previous_id + delta;
        if (id > std::numeric_limits<std::int16_t>::max()) {
            throw std::runtime_error("Compact field ID out of range");
        }
        previous_id = static_cast<int>(id);
        return {type, previous_id};
    }

    std::int64_t integer(CompactType type) {
        const auto encoded = varint();
        // Zigzag uses even numbers for nonnegative values and odd for negative.
        const auto magnitude = static_cast<std::int64_t>(encoded >> 1);
        const auto value = (encoded & 1) ? -1 - magnitude : magnitude;
        if ((type == CompactType::i16 && !fits<std::int16_t>(value)) ||
            (type == CompactType::i32 && !fits<std::int32_t>(value))) {
            throw std::runtime_error("Compact integer out of range");
        }
        return value;
    }

    std::string_view binary() {
        return take(bounded_size(varint()));
    }

    CompactList list() {
        const auto header = take_byte();
        const auto type = value_type(header & 0x0f);
        const unsigned short_size = header >> 4;
        const auto size = bounded_size(short_size == 15 ? varint() : short_size);
        return {type, size};
    }

    // Skip a field whose name or value the inventory does not use.
    void skip(CompactType type, unsigned depth = 0, bool collection_element = false) {
        if (depth > 64) {
            throw std::runtime_error("Compact nesting exceeds 64 levels");
        }
        switch (type) {
            case CompactType::boolean_true:
            case CompactType::boolean_false:
                if (collection_element && !is_encoded_boolean(take_byte())) {
                    throw std::runtime_error("Invalid Compact boolean");
                }
                return;
            case CompactType::byte: take(1); return;
            case CompactType::i16:
            case CompactType::i32:
            case CompactType::i64: integer(type); return;
            case CompactType::double_number: take(8); return;
            case CompactType::binary: binary(); return;
            case CompactType::uuid: take(16); return;
            case CompactType::list:
            case CompactType::set: {
                const auto [element_type, size] = list();
                for (std::size_t i = 0; i < size; ++i) {
                    skip(element_type, depth + 1, true);
                }
                return;
            }
            case CompactType::map: {
                const auto size = bounded_size(varint());
                if (size == 0) {
                    return;
                }
                const auto types = take_byte();
                const auto key = value_type(types >> 4);
                const auto value = value_type(types & 0x0f);
                for (std::size_t i = 0; i < size; ++i) {
                    skip(key, depth + 1, true);
                    skip(value, depth + 1, true);
                }
                return;
            }
            case CompactType::structure: {
                int previous_id = 0;
                for (auto item = field(previous_id); item.type != CompactType::stop;
                     item = field(previous_id)) {
                    skip(item.type, depth + 1);
                }
                return;
            }
            case CompactType::stop: break;
        }
        throw std::runtime_error("Invalid Compact field type");
    }

private:
    std::string_view bytes_;

    template <typename Number>
    static bool fits(std::int64_t value) {
        return value >= std::numeric_limits<Number>::min() &&
               value <= std::numeric_limits<Number>::max();
    }

    static CompactType value_type(unsigned value) {
        if (value == 0 || value > static_cast<unsigned>(CompactType::uuid)) {
            throw std::runtime_error("Invalid Compact field type");
        }
        return static_cast<CompactType>(value);
    }

    static bool is_encoded_boolean(std::uint8_t value) {
        return value == 1 || value == 2;
    }

    std::size_t bounded_size(std::uint64_t size) const {
        if (size > bytes_.size()) {
            throw std::runtime_error("Compact size exceeds remaining footer bytes");
        }
        return static_cast<std::size_t>(size);
    }

    std::string_view take(std::size_t size) {
        const auto result = bytes_.substr(0, bounded_size(size));
        bytes_.remove_prefix(size);
        return result;
    }

    std::uint8_t take_byte() {
        return static_cast<std::uint8_t>(take(1).front());
    }

    std::uint64_t varint() {
        std::uint64_t result = 0;
        for (unsigned shift = 0; shift < 64; shift += 7) {
            const auto byte = take_byte();
            if (shift == 63 && byte > 1) {
                throw std::runtime_error("Compact varint out of range");
            }
            result |= static_cast<std::uint64_t>(byte & 0x7f) << shift;
            if ((byte & 0x80) == 0) {
                return result;
            }
        }
        throw std::runtime_error("Compact varint out of range");
    }
};

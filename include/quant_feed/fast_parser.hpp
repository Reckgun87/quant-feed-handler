#pragma once

#include "serialization.hpp"
#include <cstdint>
#include <vector>
#include <string>
#include <optional>
#include <span>

namespace quant_feed {

// FAST (FIX Adapted for STreaming) protocol parser
// Used by CME, LSE, NASDAQ, and other exchanges for market data

// FAST field operators
enum class FASTOperator : uint8_t {
    None = 0,           // No operator
    Constant = 1,       // Constant value
    Default = 2,        // Default value
    Delta = 3,          // Delta from previous value
    Increment = 4,      // Increment from previous value
    Copy = 5,           // Copy from previous message
    Tail = 6            // Tail operator (variable length)
};

// FAST field types
enum class FASTType : uint8_t {
    Int32 = 0,
    UInt32 = 1,
    Int64 = 2,
    UInt64 = 3,
    Decimal = 4,        // Mantissa/exponent
    String = 5,
    ByteVector = 6,
    Boolean = 7,
    TemplateRef = 8
};

// FAST field definition
struct FASTField {
    std::string name;
    uint32_t id = 0;
    FASTType type = FASTType::Int32;
    FASTOperator op = FASTOperator::None;
    bool mandatory = true;
    bool signed_ = true;
    
    // For constant/default values
    std::vector<uint8_t> constant_value;
    
    // For decimal: exponent
    int32_t exponent = 0;
};

// FAST template (message schema)
struct FASTTemplate {
    uint32_t id = 0;
    std::string name;
    std::vector<FASTField> fields;
    
    const FASTField* find_field(uint32_t id) const {
        for (const auto& f : fields) {
            if (f.id == id) return &f;
        }
        return nullptr;
    }
};

// FAST parser state (maintains previous values for delta/inc/copy)
class FASTParserState {
    struct FieldValue {
        std::vector<uint8_t> data;
        bool present = false;
    };
    
    std::unordered_map<uint32_t, FieldValue> previous_values_;
    
public:
    void set_previous(uint32_t field_id, std::span<const uint8_t> value) {
        previous_values_[field_id].data.assign(value.begin(), value.end());
        previous_values_[field_id].present = true;
    }
    
    bool get_previous(uint32_t field_id, std::vector<uint8_t>& out) const {
        auto it = previous_values_.find(field_id);
        if (it != previous_values_.end() && it->second.present) {
            out = it->second.data;
            return true;
        }
        return false;
    }
    
    void clear() { previous_values_.clear(); }
};

// FAST decoder
class FASTDecoder {
public:
    explicit FASTDecoder(const std::vector<FASTTemplate>& templates);
    
    // Decode FAST message
    // Returns parsed fields as name -> value map
    struct DecodedMessage {
        uint32_t template_id = 0;
        std::unordered_map<std::string, std::vector<uint8_t>> fields;
        bool complete = true;
    };
    
    std::optional<DecodedMessage> decode(std::span<const uint8_t> data);
    
    // Register template from XML or binary
    void add_template(const FASTTemplate& tmpl);
    
private:
    std::unordered_map<uint32_t, FASTTemplate> templates_;
    FASTParserState state_;
    
    // Pmap (presence map) handling
    std::vector<uint8_t> read_pmap(std::span<const uint8_t> data, size_t& pos);
    bool field_present(const std::vector<uint8_t>& pmap, size_t field_idx);
    
    // Field decoding
    std::optional<std::vector<uint8_t>> decode_field(
        std::span<const uint8_t> data, size_t& pos,
        const FASTField& field, const FASTTemplate& tmpl);
    
    // Integer decoding (variable length)
    std::optional<uint64_t> decode_integer(std::span<const uint8_t> data, size_t& pos, bool signed_);
    
    // Decimal decoding
    std::optional<std::vector<uint8_t>> decode_decimal(
        std::span<const uint8_t> data, size_t& pos, int32_t exponent);
    
    // String/byte vector decoding
    std::optional<std::vector<uint8_t>> decode_bytes(
        std::span<const uint8_t> data, size_t& pos);
    
    // Apply operator
    std::optional<std::vector<uint8_t>> apply_operator(
        const FASTField& field, std::span<const uint8_t> raw_value,
        const FASTTemplate& tmpl);
};

} // namespace quant_feed
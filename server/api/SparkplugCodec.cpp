// ModBee MQTT.
//
// Licensed under the GNU Affero General Public License, Version 3, WITH
// ADDITIONAL TERMS - see LICENSE. Commercial use requires a separate licence.

#include "SparkplugCodec.h"

#include "modbee/sparkplug/v1/wire.pb.h"

#include <google/protobuf/unknown_field_set.h>

#include <zlib.h>

#include <cctype>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

namespace sparkplug_codec {

namespace v1 = modbee::app::v1;
namespace wire = modbee::sparkplug::v1;

namespace {

const char kCompressed[] = "SPBV1.0_COMPRESSED";
const size_t kMaxInflated = 16u << 20;      // a payload is at most this, once inflated

// WHAT ONE DECODE MAY BUILD. The payload is anyone's who may publish on
// spBv1.0/..., and its bytes are not its size once decoded: 16 KiB of DEFLATE
// inflates to 16 MiB of NULs, which a StringArray made sixteen million strings
// of - a gigabyte - and the gRPC target ends on bad_alloc. So every array
// element counts against one budget per decode, and an array past it is kept
// as its bytes, with why; Templates and PropertySets nest at most kMaxDepth
// deep (a Consume client's parser stops at 100 levels, and the output nests
// three for each).
const size_t kElementBudget = 4u << 20;
const int kMaxDepth = 16;
thread_local size_t tElements = 0;
thread_local int tDepth = 0;
thread_local int tCalls = 0;

// The outermost call of a decode starts the budget afresh.
struct DecodeScope {
    DecodeScope() {
        if (tCalls++ == 0) {
            tElements = kElementBudget;
            tDepth = 0;
        }
    }
    ~DecodeScope() { tCalls--; }
};

// One level deeper, while it lives; false once past kMaxDepth.
struct Deeper {
    const bool ok;
    Deeper() : ok(++tDepth <= kMaxDepth) {}
    ~Deeper() { tDepth--; }
};

// A Sparkplug string is a protobuf (proto2) string, which is not checked to be
// UTF-8; the API's are proto3 strings, which must be, or a client's parser
// refuses the whole message and its stream breaks. An invalid sequence becomes
// U+FFFD.
std::string text(const std::string& in) {
    const unsigned char* b = (const unsigned char*)in.data();
    const size_t n = in.size();
    size_t i = 0;
    for (; i < n && b[i] < 0x80; i++) {}
    if (i == n) return in;                          // ASCII: the common case, untouched
    std::string out(in, 0, i);
    while (i < n) {
        const unsigned char c = b[i];
        size_t len = c < 0x80 ? 1 : (c >> 5) == 6 ? 2 : (c >> 4) == 14 ? 3 : (c >> 3) == 30 ? 4 : 0;
        bool ok = len != 0 && i + len <= n;
        uint32_t cp = len == 1 ? c : len == 2 ? (c & 0x1F) : len == 3 ? (c & 0x0F) : (c & 0x07);
        for (size_t k = 1; ok && k < len; k++) {
            ok = (b[i + k] & 0xC0) == 0x80;
            cp = (cp << 6) | (b[i + k] & 0x3F);
        }
        // Not overlong, not a surrogate, not past U+10FFFF.
        if (ok) {
            ok = (len == 1) || (len == 2 && cp >= 0x80) || (len == 3 && cp >= 0x800 && (cp < 0xD800 || cp > 0xDFFF)) ||
                 (len == 4 && cp >= 0x10000 && cp <= 0x10FFFF);
        }
        if (ok) {
            out.append(in, i, len);
            i += len;
        } else {
            out += "\xEF\xBF\xBD";
            i++;
        }
    }
    return out;
}

// --- Datatypes ----------------------------------------------------------------

bool isArray(uint32_t t) { return t >= v1::DATATYPE_INT8_ARRAY && t <= v1::DATATYPE_DATETIME_ARRAY; }

// An array element's width in bytes, 0 for none (BooleanArray, StringArray).
size_t widthOf(uint32_t t) {
    switch (t) {
    case v1::DATATYPE_INT8_ARRAY: case v1::DATATYPE_UINT8_ARRAY: return 1;
    case v1::DATATYPE_INT16_ARRAY: case v1::DATATYPE_UINT16_ARRAY: return 2;
    case v1::DATATYPE_INT32_ARRAY: case v1::DATATYPE_UINT32_ARRAY: case v1::DATATYPE_FLOAT_ARRAY: return 4;
    case v1::DATATYPE_INT64_ARRAY: case v1::DATATYPE_UINT64_ARRAY: case v1::DATATYPE_DOUBLE_ARRAY:
    case v1::DATATYPE_DATETIME_ARRAY: return 8;
    default: return 0;
    }
}

bool isSignedArray(uint32_t t) {
    return t == v1::DATATYPE_INT8_ARRAY || t == v1::DATATYPE_INT16_ARRAY || t == v1::DATATYPE_INT32_ARRAY ||
           t == v1::DATATYPE_INT64_ARRAY;
}

// A whole number at a scalar type's width: what was sent as a uint32 or uint64.
void integerTo(uint32_t t, uint64_t raw, v1::SparkplugValue& out) {
    switch (t) {
    case v1::DATATYPE_INT8: out.set_int_value((int8_t)(uint8_t)raw); return;
    case v1::DATATYPE_INT16: out.set_int_value((int16_t)(uint16_t)raw); return;
    case v1::DATATYPE_INT32: out.set_int_value((int32_t)(uint32_t)raw); return;
    case v1::DATATYPE_INT64: out.set_int_value((int64_t)raw); return;
    case v1::DATATYPE_UINT8: out.set_uint_value(raw & 0xFFu); return;
    case v1::DATATYPE_UINT16: out.set_uint_value(raw & 0xFFFFu); return;
    case v1::DATATYPE_UINT32: out.set_uint_value(raw & 0xFFFFFFFFu); return;
    case v1::DATATYPE_BOOLEAN: out.set_boolean_value(raw != 0); return;
    default: out.set_uint_value(raw); return;      // UInt64, DateTime, and a datatype nobody stated
    }
}

// --- One scalar, whichever message carries it ---------------------------------

// The value fields every value-carrying message has, by name, with its own
// field numbers: read into this, and written back from it.
struct Scalar {
    enum Which { None, Int, Long, Float, Double, Bool, String, Bytes } which = None;
    uint64_t integer = 0;
    float f = 0;
    double d = 0;
    bool b = false;
    std::string text;
};

template <typename W>
Scalar scalarOf(const W& w) {
    Scalar s;
    if (w.has_int_value()) { s.which = Scalar::Int; s.integer = w.int_value(); }
    else if (w.has_long_value()) { s.which = Scalar::Long; s.integer = w.long_value(); }
    else if (w.has_float_value()) { s.which = Scalar::Float; s.f = w.float_value(); }
    else if (w.has_double_value()) { s.which = Scalar::Double; s.d = w.double_value(); }
    else if (w.has_boolean_value()) { s.which = Scalar::Bool; s.b = w.boolean_value(); }
    else if (w.has_string_value()) { s.which = Scalar::String; s.text = w.string_value(); }
    return s;
}

template <typename W>
void scalarInto(const Scalar& s, W& w) {
    switch (s.which) {
    case Scalar::Int: w.set_int_value((uint32_t)s.integer); break;
    case Scalar::Long: w.set_long_value(s.integer); break;
    case Scalar::Float: w.set_float_value(s.f); break;
    case Scalar::Double: w.set_double_value(s.d); break;
    case Scalar::Bool: w.set_boolean_value(s.b); break;
    case Scalar::String: w.set_string_value(s.text); break;
    default: break;
    }
}

void valueOf(uint32_t type, const Scalar& s, v1::SparkplugValue& out) {
    switch (s.which) {
    case Scalar::Int:
    case Scalar::Long: integerTo(type, s.integer, out); break;
    case Scalar::Float: out.set_float_value(s.f); break;
    case Scalar::Double: out.set_double_value(s.d); break;
    case Scalar::Bool: out.set_boolean_value(s.b); break;
    case Scalar::String: out.set_string_value(text(s.text)); break;
    case Scalar::Bytes: out.set_bytes_value(s.text); break;
    default: break;
    }
}

// A value for the wire, as its datatype says to send it; false when it cannot be.
bool scalarFor(uint32_t type, const v1::SparkplugValue& v, Scalar& s, std::string& error) {
    const auto whole = [&](bool wide) {
        s.which = wide ? Scalar::Long : Scalar::Int;
        s.integer = v.kind_case() == v1::SparkplugValue::kIntValue ? (uint64_t)v.int_value()
                    : v.kind_case() == v1::SparkplugValue::kBooleanValue ? (uint64_t)v.boolean_value()
                    : v.kind_case() == v1::SparkplugValue::kFloatValue ? (uint64_t)(int64_t)v.float_value()
                    : v.kind_case() == v1::SparkplugValue::kDoubleValue ? (uint64_t)(int64_t)v.double_value()
                                                                         : v.uint_value();
        if (!wide) s.integer = (uint32_t)s.integer;
        return true;
    };
    const auto number = [&]() -> double {
        switch (v.kind_case()) {
        case v1::SparkplugValue::kIntValue: return (double)v.int_value();
        case v1::SparkplugValue::kUintValue: return (double)v.uint_value();
        case v1::SparkplugValue::kFloatValue: return v.float_value();
        case v1::SparkplugValue::kBooleanValue: return v.boolean_value() ? 1 : 0;
        default: return v.double_value();
        }
    };
    switch (type) {
    case v1::DATATYPE_INT8: case v1::DATATYPE_INT16: case v1::DATATYPE_INT32:
    case v1::DATATYPE_UINT8: case v1::DATATYPE_UINT16: case v1::DATATYPE_UINT32: return whole(false);
    case v1::DATATYPE_INT64: case v1::DATATYPE_UINT64: case v1::DATATYPE_DATETIME: return whole(true);
    case v1::DATATYPE_FLOAT: s.which = Scalar::Float; s.f = (float)number(); return true;
    case v1::DATATYPE_DOUBLE: s.which = Scalar::Double; s.d = number(); return true;
    case v1::DATATYPE_BOOLEAN:
        s.which = Scalar::Bool;
        s.b = v.kind_case() == v1::SparkplugValue::kBooleanValue ? v.boolean_value() : number() != 0;
        return true;
    case v1::DATATYPE_STRING: case v1::DATATYPE_TEXT: case v1::DATATYPE_UUID:
        s.which = Scalar::String;
        s.text = v.string_value();
        return true;
    case v1::DATATYPE_BYTES: case v1::DATATYPE_FILE:
        s.which = Scalar::Bytes;
        s.text = v.bytes_value();
        return true;
    default:
        error = "datatype " + v1::SparkplugDataType_Name((v1::SparkplugDataType)type) + " is not a scalar";
        return false;
    }
}

// --- Arrays, packed in bytes_value --------------------------------------------

void put(std::string& out, uint64_t value, size_t width) {
    for (size_t i = 0; i < width; i++) out.push_back((char)(value >> (8 * i)));
}

uint64_t take(const unsigned char* at, size_t width) {
    uint64_t value = 0;
    for (size_t i = 0; i < width; i++) value |= (uint64_t)at[i] << (8 * i);
    return value;
}

bool unpack(uint32_t t, const std::string& bytes, v1::SparkplugArray& out, std::string& error) {
    DecodeScope scope;
    const unsigned char* data = (const unsigned char*)bytes.data();
    // How many elements it is, before any is made.
    size_t count = 0;
    if (t == v1::DATATYPE_STRING_ARRAY) {
        for (char ch : bytes) count += ch == '\0';
    } else if (t == v1::DATATYPE_BOOLEAN_ARRAY) {
        count = bytes.size() >= 4 ? (size_t)take(data, 4) : 0;
    } else if (widthOf(t) != 0) {
        count = bytes.size() / widthOf(t);
    }
    if (count > tElements) {
        error = "an array of " + std::to_string(count) + " elements: more than one message may decode to";
        return false;
    }
    tElements -= count;
    if (t == v1::DATATYPE_STRING_ARRAY) {
        size_t start = 0;
        for (size_t i = 0; i < bytes.size(); i++) {
            if (bytes[i] != '\0') continue;
            out.add_strings(text(bytes.substr(start, i - start)));
            start = i + 1;
        }
        if (start < bytes.size()) {
            error = "a StringArray ends each string with a NUL";
            return false;
        }
        return true;
    }
    if (t == v1::DATATYPE_BOOLEAN_ARRAY) {
        if (bytes.size() < 4) {
            error = "a BooleanArray starts with a 4-byte count";
            return false;
        }
        const uint32_t n = (uint32_t)take(data, 4);
        if (bytes.size() < 4 + ((size_t)n + 7) / 8) {
            error = "a BooleanArray has fewer bits than its count";
            return false;
        }
        for (uint32_t i = 0; i < n; i++) out.add_booleans(((data[4 + i / 8] >> (7 - i % 8)) & 1) != 0);
        return true;
    }
    const size_t width = widthOf(t);
    if (width == 0 || bytes.size() % width != 0) {
        error = "an array's bytes are not a whole number of its elements";
        return false;
    }
    for (size_t at = 0; at < bytes.size(); at += width) {
        const uint64_t raw = take(data + at, width);
        if (t == v1::DATATYPE_FLOAT_ARRAY) {
            const uint32_t bits = (uint32_t)raw;
            float f;
            std::memcpy(&f, &bits, sizeof f);
            out.add_floats(f);
        } else if (t == v1::DATATYPE_DOUBLE_ARRAY) {
            double d;
            std::memcpy(&d, &raw, sizeof d);
            out.add_doubles(d);
        } else if (isSignedArray(t)) {
            const int shift = (int)(64 - 8 * width);
            out.add_ints((int64_t)(raw << shift) >> shift);
        } else {
            out.add_uints(raw);
        }
    }
    return true;
}

std::string pack(uint32_t t, const v1::SparkplugArray& a) {
    std::string out;
    if (t == v1::DATATYPE_STRING_ARRAY) {
        for (const std::string& s : a.strings()) {
            out += s;
            out.push_back('\0');
        }
        return out;
    }
    if (t == v1::DATATYPE_BOOLEAN_ARRAY) {
        put(out, (uint64_t)a.booleans_size(), 4);
        out.resize(4 + ((size_t)a.booleans_size() + 7) / 8, '\0');
        for (int i = 0; i < a.booleans_size(); i++) {
            if (a.booleans(i)) out[4 + i / 8] = (char)(out[4 + i / 8] | (1 << (7 - i % 8)));
        }
        return out;
    }
    const size_t width = widthOf(t);
    if (t == v1::DATATYPE_FLOAT_ARRAY) {
        for (float f : a.floats()) {
            uint32_t bits;
            std::memcpy(&bits, &f, sizeof bits);
            put(out, bits, 4);
        }
    } else if (t == v1::DATATYPE_DOUBLE_ARRAY) {
        for (double d : a.doubles()) {
            uint64_t bits;
            std::memcpy(&bits, &d, sizeof bits);
            put(out, bits, 8);
        }
    } else if (isSignedArray(t)) {
        for (int64_t v : a.ints()) put(out, (uint64_t)v, width);
    } else {
        for (uint64_t v : a.uints()) put(out, v, width);
    }
    return out;
}

// --- Structures ---------------------------------------------------------------

bool metricOf(const wire::Payload::Metric& w, v1::SparkplugMetric& out, std::string& error);
bool metricFor(const v1::SparkplugMetric& m, wire::Payload::Metric& w, std::string& error);

void propertySetOf(const wire::Payload::PropertySet& w, v1::SparkplugPropertySet& out) {
    Deeper deeper;
    if (!deeper.ok) return;                         // nested past kMaxDepth: left out
    for (int i = 0; i < w.keys_size() && i < w.values_size(); i++) {
        const wire::Payload::PropertyValue& pv = w.values(i);
        v1::SparkplugProperty* p = out.add_properties();
        p->set_key(text(w.keys(i)));
        p->set_type((v1::SparkplugDataType)pv.type());
        p->set_is_null(pv.is_null());
        if (pv.has_propertyset_value()) {
            propertySetOf(pv.propertyset_value(), *p->mutable_set());
        } else if (pv.has_propertysets_value()) {
            for (const wire::Payload::PropertySet& set : pv.propertysets_value().propertyset()) {
                propertySetOf(set, *p->add_sets());
            }
        } else if (!pv.is_null()) {
            valueOf(pv.type(), scalarOf(pv), *p->mutable_value());
        }
    }
}

bool propertySetFor(const v1::SparkplugPropertySet& set, wire::Payload::PropertySet& w, std::string& error) {
    for (const v1::SparkplugProperty& p : set.properties()) {
        w.add_keys(p.key());
        wire::Payload::PropertyValue* pv = w.add_values();
        pv->set_type(p.type());
        if (p.is_null()) {
            pv->set_is_null(true);
        } else if (p.type() == v1::DATATYPE_PROPERTY_SET) {
            if (!propertySetFor(p.set(), *pv->mutable_propertyset_value(), error)) return false;
        } else if (p.type() == v1::DATATYPE_PROPERTY_SET_LIST) {
            for (const v1::SparkplugPropertySet& one : p.sets()) {
                if (!propertySetFor(one, *pv->mutable_propertysets_value()->add_propertyset(), error)) return false;
            }
        } else {
            Scalar s;
            if (!scalarFor(p.type(), p.value(), s, error)) {
                error = "property " + p.key() + ": " + error;
                return false;
            }
            scalarInto(s, *pv);
        }
    }
    return true;
}

void dataSetOf(const wire::Payload::DataSet& w, v1::SparkplugDataSet& out) {
    for (const std::string& c : w.columns()) out.add_columns(text(c));
    for (uint32_t t : w.types()) out.add_types((v1::SparkplugDataType)t);
    for (const wire::Payload::DataSet::Row& row : w.rows()) {
        v1::SparkplugRow* r = out.add_rows();
        for (int i = 0; i < row.elements_size(); i++) {
            valueOf(i < w.types_size() ? w.types(i) : 0, scalarOf(row.elements(i)), *r->add_values());
        }
    }
}

bool dataSetFor(const v1::SparkplugDataSet& d, wire::Payload::DataSet& w, std::string& error) {
    w.set_num_of_columns((uint64_t)d.columns_size());
    for (const std::string& c : d.columns()) w.add_columns(c);
    for (int t : d.types()) w.add_types((uint32_t)t);
    for (const v1::SparkplugRow& row : d.rows()) {
        wire::Payload::DataSet::Row* r = w.add_rows();
        for (int i = 0; i < row.values_size(); i++) {
            Scalar s;
            if (!scalarFor(i < d.types_size() ? d.types(i) : 0, row.values(i), s, error)) return false;
            scalarInto(s, *r->add_elements());
        }
    }
    return true;
}

void templateOf(const wire::Payload::Template& w, v1::SparkplugTemplate& out, std::string& error) {
    Deeper deeper;
    if (!deeper.ok) {
        if (error.empty()) error = "Templates nested more than " + std::to_string(kMaxDepth) + " deep";
        return;
    }
    out.set_version(text(w.version()));
    out.set_template_ref(text(w.template_ref()));
    out.set_is_definition(w.is_definition());
    for (const wire::Payload::Metric& m : w.metrics()) metricOf(m, *out.add_metrics(), error);
    for (const wire::Payload::Template::Parameter& p : w.parameters()) {
        v1::SparkplugParameter* param = out.add_parameters();
        param->set_name(text(p.name()));
        param->set_type((v1::SparkplugDataType)p.type());
        valueOf(p.type(), scalarOf(p), *param->mutable_value());
    }
}

bool templateFor(const v1::SparkplugTemplate& t, wire::Payload::Template& w, std::string& error) {
    if (!t.version().empty()) w.set_version(t.version());
    if (!t.template_ref().empty()) w.set_template_ref(t.template_ref());
    w.set_is_definition(t.is_definition());
    for (const v1::SparkplugMetric& m : t.metrics()) {
        if (!metricFor(m, *w.add_metrics(), error)) return false;
    }
    for (const v1::SparkplugParameter& p : t.parameters()) {
        wire::Payload::Template::Parameter* param = w.add_parameters();
        param->set_name(p.name());
        param->set_type(p.type());
        if (p.has_value() && p.value().kind_case() != v1::SparkplugValue::KIND_NOT_SET) {
            Scalar s;
            if (!scalarFor(p.type(), p.value(), s, error)) return false;
            scalarInto(s, *param);
        }
    }
    return true;
}

bool metricOf(const wire::Payload::Metric& w, v1::SparkplugMetric& out, std::string& error) {
    out.set_name(text(w.name()));
    if (w.has_alias()) out.set_alias(w.alias());
    if (w.has_timestamp()) out.set_timestamp(w.timestamp());
    out.set_datatype((v1::SparkplugDataType)w.datatype());
    out.set_is_historical(w.is_historical());
    out.set_is_transient(w.is_transient());
    out.set_is_null(w.is_null());
    if (w.has_metadata()) {
        const wire::Payload::MetaData& md = w.metadata();
        v1::SparkplugMetaData* m = out.mutable_metadata();
        m->set_is_multi_part(md.is_multi_part());
        m->set_content_type(text(md.content_type()));
        m->set_size(md.size());
        m->set_seq(md.seq());
        m->set_file_name(text(md.file_name()));
        m->set_file_type(text(md.file_type()));
        m->set_md5(text(md.md5()));
        m->set_description(text(md.description()));
    }
    if (w.has_properties()) {
        v1::SparkplugPropertySet set;
        propertySetOf(w.properties(), set);
        for (const v1::SparkplugProperty& p : set.properties()) *out.add_properties() = p;
    }
    if (w.is_null()) return true;
    const uint32_t t = w.datatype();
    v1::SparkplugValue& v = *out.mutable_value();
    if (w.has_dataset_value()) {
        dataSetOf(w.dataset_value(), *v.mutable_dataset_value());
    } else if (w.has_template_value()) {
        templateOf(w.template_value(), *v.mutable_template_value(), error);
    } else if (w.has_bytes_value()) {
        if (isArray(t)) {
            std::string why;
            if (!unpack(t, w.bytes_value(), *v.mutable_array_value(), why)) {
                // Kept as it came, and said why - unless it is large: an array
                // past the budget, sent back whole, was a reply bigger than a
                // gRPC client takes.
                if (w.bytes_value().size() <= 65536) v.set_bytes_value(w.bytes_value());
                else v.clear_kind();
                if (error.empty()) error = "metric " + text(w.name()) + ": " + why;
            }
        } else {
            v.set_bytes_value(w.bytes_value());
        }
    } else {
        valueOf(t, scalarOf(w), v);
    }
    return true;
}

bool metricFor(const v1::SparkplugMetric& m, wire::Payload::Metric& w, std::string& error) {
    if (!m.name().empty()) w.set_name(m.name());
    if (m.has_alias()) w.set_alias(m.alias());
    if (m.has_timestamp()) w.set_timestamp(m.timestamp());
    const uint32_t t = m.datatype();
    if (t != v1::DATATYPE_UNKNOWN) w.set_datatype(t);
    if (m.is_historical()) w.set_is_historical(true);
    if (m.is_transient()) w.set_is_transient(true);
    if (m.has_metadata()) {
        const v1::SparkplugMetaData& md = m.metadata();
        wire::Payload::MetaData* out = w.mutable_metadata();
        if (md.is_multi_part()) out->set_is_multi_part(true);
        if (!md.content_type().empty()) out->set_content_type(md.content_type());
        if (md.size()) out->set_size(md.size());
        if (md.seq()) out->set_seq(md.seq());
        if (!md.file_name().empty()) out->set_file_name(md.file_name());
        if (!md.file_type().empty()) out->set_file_type(md.file_type());
        if (!md.md5().empty()) out->set_md5(md.md5());
        if (!md.description().empty()) out->set_description(md.description());
    }
    if (m.properties_size() > 0) {
        v1::SparkplugPropertySet set;
        for (const v1::SparkplugProperty& p : m.properties()) *set.add_properties() = p;
        if (!propertySetFor(set, *w.mutable_properties(), error)) return false;
    }
    const bool none = !m.has_value() || m.value().kind_case() == v1::SparkplugValue::KIND_NOT_SET;
    if (m.is_null() || none) {
        if (m.is_null()) w.set_is_null(true);
        return true;
    }
    const v1::SparkplugValue& v = m.value();
    std::string why;
    if (t == v1::DATATYPE_DATASET) {
        if (!dataSetFor(v.dataset_value(), *w.mutable_dataset_value(), why)) goto refused;
    } else if (t == v1::DATATYPE_TEMPLATE) {
        if (!templateFor(v.template_value(), *w.mutable_template_value(), why)) goto refused;
    } else if (isArray(t)) {
        w.set_bytes_value(pack(t, v.array_value()));
    } else {
        Scalar s;
        if (!scalarFor(t, v, s, why)) goto refused;
        if (s.which == Scalar::Bytes) w.set_bytes_value(s.text);
        else scalarInto(s, w);
    }
    return true;
refused:
    error = "metric " + (m.name().empty() ? "alias " + std::to_string(m.alias()) : m.name()) + ": " + why;
    return false;
}

// --- Compression ----------------------------------------------------------------

bool inflate(const std::string& in, int windowBits, std::string& out) {
    z_stream z;
    std::memset(&z, 0, sizeof z);
    if (inflateInit2(&z, windowBits) != Z_OK) return false;
    z.next_in = (Bytef*)in.data();
    z.avail_in = (uInt)in.size();
    out.clear();
    char chunk[16384];
    int result = Z_OK;
    while (result == Z_OK) {
        z.next_out = (Bytef*)chunk;
        z.avail_out = sizeof chunk;
        result = ::inflate(&z, Z_NO_FLUSH);
        out.append(chunk, sizeof chunk - z.avail_out);
        if (out.size() > kMaxInflated) result = Z_BUF_ERROR;
    }
    inflateEnd(&z);
    return result == Z_STREAM_END;
}

bool deflate(const std::string& in, std::string& out) {
    uLongf size = compressBound((uLong)in.size());
    out.resize(size);
    if (compress2((Bytef*)&out[0], &size, (const Bytef*)in.data(), (uLong)in.size(), Z_BEST_SPEED) != Z_OK) {
        return false;
    }
    out.resize(size);
    return true;
}

} // namespace

bool isSparkplugTopic(const std::string& topic) { return topic.compare(0, 8, "spBv1.0/") == 0; }

namespace {

// The name a host gave `alias`. `names` lists the message's aliased metrics in
// the order they came, so the i-th metric's is almost always names[i] (or near
// it, past metrics with no alias): looked for there first, the whole list only
// if not - a scan for every metric was 100 x 100 comparisons a DDATA.
const AppSparkplugName* nameFor(const std::vector<AppSparkplugName>& names, size_t i, uint64_t alias) {
    if (names.empty()) return nullptr;
    const size_t from = i < names.size() ? i : names.size() - 1;
    for (size_t k = from + 1; k-- > 0;) {
        if (!names[k].byName && names[k].alias == alias) return &names[k];
        if (from - k >= 4) break;
    }
    for (const AppSparkplugName& n : names) {
        if (!n.byName && n.alias == alias) return &n;
    }
    return nullptr;
}

// A Template's members that name no datatype, given the birth's: by their
// path from the metric ("<metric>\x1f<member>"), else by the definition the
// instance names ("\x1e<definition>\x1f<member>").
const AppSparkplugName* namedFor(const std::vector<AppSparkplugName>& names, size_t i, const char* name,
                                 size_t length);
void membersTyped(wire::Payload::Template& t, const std::string& path, const std::vector<AppSparkplugName>& names,
                  int depth) {
    if (depth > kMaxDepth) return;
    for (wire::Payload::Metric& member : *t.mutable_metrics()) {
        if (member.name().empty()) continue;
        const std::string at = path + '\x1f' + member.name();
        if (!member.has_datatype()) {
            const AppSparkplugName* n = namedFor(names, names.size(), at.data(), at.size());
            if (n == nullptr && !t.template_ref().empty()) {
                const std::string defined = "\x1e" + t.template_ref() + '\x1f' + member.name();
                n = namedFor(names, names.size(), defined.data(), defined.size());
            }
            if (n != nullptr && n->datatype != 0) member.set_datatype(n->datatype);
        }
        if (member.has_template_value()) membersTyped(*member.mutable_template_value(), at, names, depth + 1);
    }
}

// A metric named in the message with no alias: what its birth said it is.
const AppSparkplugName* namedFor(const std::vector<AppSparkplugName>& names, size_t i, const char* name,
                                 size_t length) {
    if (names.empty() || length == 0) return nullptr;
    auto same = [&](const AppSparkplugName& n) {
        return n.byName && n.name.size() == length && std::memcmp(n.name.data(), name, length) == 0;
    };
    const size_t from = i < names.size() ? i : names.size() - 1;
    for (size_t k = from + 1; k-- > 0;) {
        if (same(names[k])) return &names[k];
        if (from - k >= 4) break;
    }
    for (const AppSparkplugName& n : names) {
        if (same(n)) return &n;
    }
    return nullptr;
}

} // namespace

namespace {

// The topic's part of a decode: kind, group, node, device - and the whole of a
// STATE. 1: its payload is next; 0: done (a STATE); -1: not one (out's error).
int topicInto(const std::string& topic, const std::string& payload, v1::SparkplugMessage& out) {
    std::vector<std::string> parts;
    size_t start = 0;
    for (size_t i = 0; i <= topic.size(); i++) {
        if (i == topic.size() || topic[i] == '/') {
            parts.push_back(topic.substr(start, i - start));
            start = i + 1;
        }
    }
    if (parts.size() < 3 || parts[0] != "spBv1.0") {
        out.set_error("not a Sparkplug B topic");
        return -1;
    }
    if (parts[1] == "STATE") {
        out.set_kind(v1::SPARKPLUG_STATE);
        out.set_host_id(parts[2]);
        // {"online": true, "timestamp": 1700000000000}
        // The value of "online", whatever the spacing - not any "online":true in it.
        bool online = false;
        const size_t key = payload.find("\"online\"");
        if (key != std::string::npos) {
            size_t v = key + 8;
            while (v < payload.size() && (payload[v] == ' ' || payload[v] == '\t' || payload[v] == ':')) v++;
            online = payload.compare(v, 4, "true") == 0;
        }
        const size_t at = payload.find("\"timestamp\"");
        if (at == std::string::npos) {
            out.set_error("a STATE payload is {\"online\": ..., \"timestamp\": ...}");
            return -1;
        }
        const size_t colon = payload.find(':', at);
        out.set_online(online);
        out.set_state_timestamp(colon == std::string::npos ? 0 : std::strtoull(payload.c_str() + colon + 1, nullptr, 10));
        return 0;
    }
    static const struct { const char* name; v1::SparkplugKind kind; bool device; } kKinds[] = {
        {"NBIRTH", v1::SPARKPLUG_NBIRTH, false}, {"NDEATH", v1::SPARKPLUG_NDEATH, false},
        {"DBIRTH", v1::SPARKPLUG_DBIRTH, true},  {"DDEATH", v1::SPARKPLUG_DDEATH, true},
        {"NDATA", v1::SPARKPLUG_NDATA, false},   {"DDATA", v1::SPARKPLUG_DDATA, true},
        {"NCMD", v1::SPARKPLUG_NCMD, false},     {"DCMD", v1::SPARKPLUG_DCMD, true},
    };
    bool known = false, device = false;
    for (const auto& k : kKinds) {
        if (parts.size() >= 3 && parts[2] == k.name) {
            out.set_kind(k.kind);
            known = true;
            device = k.device;
        }
    }
    out.set_group(parts[1]);
    if (!known || parts.size() != (device ? 5u : 4u)) {
        out.set_error("not a Sparkplug B topic: spBv1.0/<group>/<type>/<node>[/<device>]");
        return -1;
    }
    out.set_node(parts[3]);
    if (device) out.set_device(parts[4]);
    return 1;
}

// The payload's part, through protobuf: every kind of metric there is.
bool payloadInto(const std::string& payload, v1::SparkplugMessage& out, const std::vector<AppSparkplugName>* names) {
    // One payload per thread, parsed into again and again: its metrics, and
    // their strings, are kept for the next - a parse made and freed every one,
    // a hundred allocations a message. One that grew past a big birth's size
    // is let go, so a thread does not hold the largest it ever saw.
    thread_local std::unique_ptr<wire::Payload> tPayload;
    if (!tPayload || tPayload->metrics_size() > 4096) tPayload.reset(new wire::Payload());
    wire::Payload& w = *tPayload;
    if (!w.ParseFromString(payload)) {
        out.set_error("the payload is not a Sparkplug B payload");
        return false;
    }
    v1::SparkplugPayload& p = *out.mutable_payload();
    if (w.uuid() == kCompressed) {
        std::string algorithm = "DEFLATE";
        for (const wire::Payload::Metric& m : w.metrics()) {
            if (m.name() == "algorithm") algorithm = m.string_value();
        }
        for (char& c : algorithm) c = (char)std::toupper((unsigned char)c);
        std::string inner;
        const bool inflated = algorithm == "GZIP" ? inflate(w.body(), 31, inner)
                                                  : (inflate(w.body(), 15, inner) || inflate(w.body(), -15, inner));
        wire::Payload unpacked;
        if (!inflated || !unpacked.ParseFromString(inner) || unpacked.uuid() == kCompressed) {
            out.set_error("a compressed payload (" + algorithm + ") that does not inflate to one payload");
            return false;
        }
        w.Swap(&unpacked);
        p.set_compressed(true);
    }
    if (w.has_timestamp()) p.set_timestamp(w.timestamp());
    if (w.has_seq()) p.set_seq(w.seq());
    p.set_uuid(text(w.uuid()));
    p.set_body(w.body());
    std::string error;
    p.mutable_metrics()->Reserve(w.metrics_size());
    for (int i = 0; i < w.metrics_size(); i++) {
        wire::Payload::Metric& m = *w.mutable_metrics(i);
        // Alias only: the name and datatype the birth gave it, before its value is read at that datatype.
        if (names != nullptr && m.has_alias() && m.name().empty()) {
            const AppSparkplugName* n = nameFor(*names, (size_t)i, m.alias());
            if (n != nullptr) {
                if (!n->name.empty()) m.set_name(n->name);
                if (!m.has_datatype() && n->datatype != 0) m.set_datatype(n->datatype);
            }
        }
        // Named, no datatype: the birth's, found by name.
        if (names != nullptr && !m.has_datatype() && !m.name().empty() && !m.has_alias()) {
            const AppSparkplugName* n = namedFor(*names, (size_t)i, m.name().data(), m.name().size());
            if (n != nullptr && n->datatype != 0) m.set_datatype(n->datatype);
        }
        // A Template's members, named with no datatype: the birth's.
        if (names != nullptr && m.has_template_value() && !m.name().empty()) {
            membersTyped(*m.mutable_template_value(), m.name(), *names, 0);
        }
        metricOf(m, *p.add_metrics(), error);
    }
    // The error names what the payload named, and that is anyone's bytes: as
    // UTF-8, or the client's parser refuses the whole message and its stream.
    if (!error.empty()) out.set_error(text(error));
    return error.empty();
}

// --- The one-pass way, for a payload of plain metrics --------------------------
//
// Sparkplug's bytes are read field by field and the API's written as they go:
// no wire::Payload, no SparkplugMetric, no strings made - a decode that built
// both was the largest single cost of a server feeding one platform. It does
// exactly what payloadInto() and metricOf() do for these metrics, and gives up
// (false: payloadInto() then) on anything else, or on anything it is not sure
// of: a field of the wrong wire type, a payload that does not parse.

class WireIn {
public:
    WireIn(const uint8_t* at, size_t length) : _at(at), _end(at + length) {}
    bool done() const { return _at >= _end; }
    bool varint(uint64_t& v) {
        v = 0;
        for (int shift = 0; shift < 64; shift += 7) {
            if (_at >= _end) return false;
            const uint8_t b = *_at++;
            v |= (uint64_t)(b & 0x7F) << shift;
            if ((b & 0x80) == 0) return true;
        }
        return false;
    }
    bool key(uint32_t& field, uint32_t& type) {
        uint64_t k;
        if (!varint(k) || (k >> 3) == 0 || (k >> 3) > 0x1FFFFFFF) return false;
        field = (uint32_t)(k >> 3);
        type = (uint32_t)(k & 7);
        return true;
    }
    bool fixed32(uint32_t& v) {
        if (_end - _at < 4) return false;
        v = (uint32_t)_at[0] | ((uint32_t)_at[1] << 8) | ((uint32_t)_at[2] << 16) | ((uint32_t)_at[3] << 24);
        _at += 4;
        return true;
    }
    bool fixed64(uint64_t& v) {
        uint32_t lo, hi;
        if (!fixed32(lo) || !fixed32(hi)) return false;
        v = (uint64_t)lo | ((uint64_t)hi << 32);
        return true;
    }
    bool span(const uint8_t*& at, size_t& length) {
        uint64_t n;
        if (!varint(n) || n > (uint64_t)(_end - _at)) return false;
        at = _at;
        length = (size_t)n;
        _at += n;
        return true;
    }
    // A field nobody reads here, passed over as protobuf would keep it aside.
    bool skip(uint32_t type) {
        uint64_t v;
        const uint8_t* at;
        size_t n;
        switch (type) {
        case 0: return varint(v);
        case 1: return fixed64(v);
        case 2: return span(at, n);
        case 5: { uint32_t w; return fixed32(w); }
        default: return false;     // groups, and what is not a wire type
        }
    }

private:
    const uint8_t* _at;
    const uint8_t* _end;
};

void putVarint(std::string& out, uint64_t v) {
    while (v >= 0x80) {
        out.push_back((char)(v | 0x80));
        v >>= 7;
    }
    out.push_back((char)v);
}
void putKey(std::string& out, uint32_t field, uint32_t type) { putVarint(out, ((uint64_t)field << 3) | type); }
void putFixed32(std::string& out, uint32_t v) {
    for (int i = 0; i < 4; i++) out.push_back((char)(v >> (8 * i)));
}
void putFixed64(std::string& out, uint64_t v) {
    for (int i = 0; i < 8; i++) out.push_back((char)(v >> (8 * i)));
}
// A proto3 string, as text() leaves it.
void putText(std::string& out, uint32_t field, const char* at, size_t n) {
    size_t i = 0;
    while (i < n && (unsigned char)at[i] < 0x80) i++;
    if (i == n) {
        putKey(out, field, 2);
        putVarint(out, n);
        out.append(at, n);
        return;
    }
    const std::string clean = text(std::string(at, n));
    putKey(out, field, 2);
    putVarint(out, clean.size());
    out += clean;
}
void putSpan(std::string& out, uint32_t field, const std::string& inner) {
    putKey(out, field, 2);
    putVarint(out, inner.size());
    out += inner;
}

// One metric: false to leave the whole payload to payloadInto().
bool metricWire(const uint8_t* at, size_t length, const std::vector<AppSparkplugName>* names, size_t index,
                std::string& out, std::string& value) {
    WireIn in(at, length);
    const char* name = nullptr;
    size_t nameLength = 0;
    uint64_t alias = 0, timestamp = 0, datatype = 0;
    bool hasAlias = false, hasTimestamp = false, hasDatatype = false;
    bool historical = false, transient = false, isNull = false;
    enum { None, Int, Long, Float, Double, Bool, String } which = None;    // a oneof: the last one read
    uint64_t integer = 0, d = 0;
    uint32_t f = 0;
    const uint8_t* str = nullptr;
    size_t strLength = 0;
    while (!in.done()) {
        uint32_t field, type;
        if (!in.key(field, type)) return false;
        uint64_t v = 0;
        const uint8_t* s = nullptr;
        size_t n = 0;
        if (field >= 8 && field <= 9) return false;      // metadata, properties
        if (field >= 16 && field <= 19) return false;    // bytes, DataSet, Template, extension
        if (field > 19) {
            if (!in.skip(type)) return false;
            continue;
        }
        const bool spanField = field == 1 || field == 15;
        const uint32_t want = spanField ? 2 : field == 12 ? 5 : field == 13 ? 1 : 0;
        if (type != want) return false;
        switch (field) {
        case 1: if (!in.span(s, n)) return false; name = (const char*)s; nameLength = n; break;
        case 2: if (!in.varint(alias)) return false; hasAlias = true; break;
        case 3: if (!in.varint(timestamp)) return false; hasTimestamp = true; break;
        case 4: if (!in.varint(v)) return false; datatype = (uint32_t)v; hasDatatype = true; break;
        case 5: if (!in.varint(v)) return false; historical = v != 0; break;
        case 6: if (!in.varint(v)) return false; transient = v != 0; break;
        case 7: if (!in.varint(v)) return false; isNull = v != 0; break;
        case 10: if (!in.varint(v)) return false; which = Int; integer = (uint32_t)v; break;
        case 11: if (!in.varint(v)) return false; which = Long; integer = v; break;
        case 12: { uint32_t w; if (!in.fixed32(w)) return false; which = Float; f = w; break; }
        case 13: if (!in.fixed64(d)) return false; which = Double; break;
        case 14: if (!in.varint(v)) return false; which = Bool; integer = v != 0; break;
        case 15: if (!in.span(s, n)) return false; which = String; str = s; strLength = n; break;
        default: return false;
        }
    }
    // Alias only: the name and datatype the birth gave it.
    if (names != nullptr && hasAlias && nameLength == 0) {
        const AppSparkplugName* found = nameFor(*names, index, alias);
        if (found != nullptr) {
            if (!found->name.empty()) {
                name = found->name.data();
                nameLength = found->name.size();
            }
            if (!hasDatatype && found->datatype != 0) datatype = found->datatype;
        }
    }
    // Named, no datatype: the birth's, found by name.
    if (names != nullptr && !hasAlias && !hasDatatype && nameLength > 0) {
        const AppSparkplugName* found = namedFor(*names, index, name, nameLength);
        if (found != nullptr && found->datatype != 0) datatype = found->datatype;
    }
    if (datatype > 0x7FFFFFFFu) return false;     // an enum past int32: protobuf's way, not ours
    const uint32_t t = (uint32_t)datatype;
    out.clear();
    if (nameLength > 0) putText(out, 1, name, nameLength);
    if (hasAlias) { putKey(out, 2, 0); putVarint(out, alias); }
    if (hasTimestamp) { putKey(out, 3, 0); putVarint(out, timestamp); }
    if (t != 0) { putKey(out, 4, 0); putVarint(out, t); }
    if (historical) { putKey(out, 5, 0); putVarint(out, 1); }
    if (transient) { putKey(out, 6, 0); putVarint(out, 1); }
    if (isNull) { putKey(out, 7, 0); putVarint(out, 1); }
    if (isNull) return true;
    value.clear();
    switch (which) {
    case Int:
    case Long:
        // integerTo()
        switch (t) {
        case v1::DATATYPE_INT8: putKey(value, 1, 0); putVarint(value, (uint64_t)(int64_t)(int8_t)(uint8_t)integer); break;
        case v1::DATATYPE_INT16: putKey(value, 1, 0); putVarint(value, (uint64_t)(int64_t)(int16_t)(uint16_t)integer); break;
        case v1::DATATYPE_INT32: putKey(value, 1, 0); putVarint(value, (uint64_t)(int64_t)(int32_t)(uint32_t)integer); break;
        case v1::DATATYPE_INT64: putKey(value, 1, 0); putVarint(value, integer); break;
        case v1::DATATYPE_UINT8: putKey(value, 2, 0); putVarint(value, integer & 0xFFu); break;
        case v1::DATATYPE_UINT16: putKey(value, 2, 0); putVarint(value, integer & 0xFFFFu); break;
        case v1::DATATYPE_UINT32: putKey(value, 2, 0); putVarint(value, integer & 0xFFFFFFFFu); break;
        case v1::DATATYPE_BOOLEAN: putKey(value, 5, 0); putVarint(value, integer != 0 ? 1 : 0); break;
        default: putKey(value, 2, 0); putVarint(value, integer); break;
        }
        break;
    case Float: putKey(value, 3, 5); putFixed32(value, f); break;
    case Double: putKey(value, 4, 1); putFixed64(value, d); break;
    case Bool: putKey(value, 5, 0); putVarint(value, integer); break;
    case String: putText(value, 6, (const char*)str, strLength); break;
    case None: break;
    }
    putSpan(out, 10, value);
    return true;
}

// The payload, as SparkplugPayload's bytes; false: payloadInto()'s.
bool payloadWire(const std::string& payload, const std::vector<AppSparkplugName>* names, std::string& out) {
    WireIn in((const uint8_t*)payload.data(), payload.size());
    uint64_t timestamp = 0, seq = 0;
    bool hasTimestamp = false, hasSeq = false;
    const uint8_t* uuid = nullptr;
    size_t uuidLength = 0;
    thread_local std::string metrics, metric, value;
    metrics.clear();
    size_t index = 0;
    while (!in.done()) {
        uint32_t field, type;
        if (!in.key(field, type)) return false;
        if (field > 5) {
            if (!in.skip(type)) return false;
            continue;
        }
        if (type != (field == 2 || field == 4 || field == 5 ? 2u : 0u)) return false;
        const uint8_t* s;
        size_t n;
        switch (field) {
        case 1: if (!in.varint(timestamp)) return false; hasTimestamp = true; break;
        case 3: if (!in.varint(seq)) return false; hasSeq = true; break;
        case 4: if (!in.span(s, n)) return false; uuid = s; uuidLength = n; break;
        case 5: return false;      // a body: payloadInto() keeps it
        case 2:
            if (!in.span(s, n) || !metricWire(s, n, names, index++, metric, value)) return false;
            putSpan(metrics, 2, metric);
            break;
        default: return false;
        }
    }
    if (uuidLength == sizeof kCompressed - 1 && std::memcmp(uuid, kCompressed, uuidLength) == 0) return false;
    out.clear();
    if (hasTimestamp) { putKey(out, 1, 0); putVarint(out, timestamp); }
    out += metrics;
    if (hasSeq) { putKey(out, 3, 0); putVarint(out, seq); }
    if (uuidLength > 0) putText(out, 4, (const char*)uuid, uuidLength);
    return true;
}

} // namespace

bool decode(const std::string& topic, const std::string& payload, v1::SparkplugMessage& out,
            const std::vector<AppSparkplugName>* names) {
    DecodeScope scope;
    const int topicSays = topicInto(topic, payload, out);
    if (topicSays <= 0) return topicSays == 0;
    return payloadInto(payload, out, names);
}

bool decodeForStream(const std::string& topic, const std::string& payload, v1::SparkplugMessage& out,
                     const std::vector<AppSparkplugName>* names) {
    DecodeScope scope;
    const int topicSays = topicInto(topic, payload, out);
    if (topicSays <= 0) return topicSays == 0;
    std::string bytes;
    if (!payloadWire(payload, names, bytes)) return payloadInto(payload, out, names);
    // SparkplugMessage.payload (6), as its bytes: written as they are.
    out.GetReflection()->MutableUnknownFields(&out)->AddLengthDelimited(6, bytes);
    return true;
}

bool encode(const v1::SparkplugPayload& payload, bool compress, std::string& out, std::string& error) {
    wire::Payload w;
    if (payload.has_timestamp()) w.set_timestamp(payload.timestamp());
    if (payload.has_seq()) w.set_seq(payload.seq());
    if (!payload.uuid().empty()) w.set_uuid(payload.uuid());
    if (!payload.body().empty()) w.set_body(payload.body());
    for (const v1::SparkplugMetric& m : payload.metrics()) {
        if (!metricFor(m, *w.add_metrics(), error)) return false;
    }
    std::string bytes;
    if (!w.SerializeToString(&bytes)) {
        error = "the payload could not be written";
        return false;
    }
    if (!compress) {
        out.swap(bytes);
        return true;
    }
    wire::Payload outer;
    if (payload.has_timestamp()) outer.set_timestamp(payload.timestamp());
    if (payload.has_seq()) outer.set_seq(payload.seq());
    outer.set_uuid(kCompressed);
    std::string body;
    if (!deflate(bytes, body)) {
        error = "the payload could not be compressed";
        return false;
    }
    outer.set_body(body);
    wire::Payload::Metric* algorithm = outer.add_metrics();
    algorithm->set_name("algorithm");
    algorithm->set_datatype(v1::DATATYPE_STRING);
    algorithm->set_string_value("DEFLATE");
    return outer.SerializeToString(&out);
}

} // namespace sparkplug_codec

namespace sparkplug_codec {

std::string utf8(const std::string& in) { return text(in); }

bool encodeTemplate(const v1::SparkplugTemplate& value, std::string& out, std::string& error) {
    wire::Payload::Template w;
    if (!templateFor(value, w, error)) return false;
    out = w.SerializeAsString();
    return true;
}

bool encodePropertySet(const v1::SparkplugPropertySet& set, std::string& out, std::string& error) {
    wire::Payload::PropertySet w;
    if (!propertySetFor(set, w, error)) return false;
    out = w.SerializeAsString();
    return true;
}

bool decodePropertySet(const std::string& bytes, v1::SparkplugPropertySet& out, std::string& error) {
    DecodeScope scope;
    wire::Payload::PropertySet w;
    if (!w.ParseFromString(bytes)) {
        error = "not a PropertySet";
        return false;
    }
    propertySetOf(w, out);
    return true;
}

bool decodeTemplate(const std::string& bytes, v1::SparkplugTemplate& out, std::string& error) {
    DecodeScope scope;
    wire::Payload::Template w;
    if (!w.ParseFromString(bytes)) {
        error = "not a Template";
        return false;
    }
    templateOf(w, out, error);
    return error.empty();
}

bool encodeValue(uint32_t t, const v1::SparkplugValue& value, std::string& out, std::string& error) {
    if (isArray(t)) {
        if (value.kind_case() != v1::SparkplugValue::kArrayValue) {
            error = "an array metric takes array_value";
            return false;
        }
        out = pack(t, value.array_value());
        return true;
    }
    if (t == v1::DATATYPE_DATASET) {
        if (value.kind_case() != v1::SparkplugValue::kDatasetValue) {
            error = "a DataSet metric takes dataset_value";
            return false;
        }
        wire::Payload::DataSet w;
        if (!dataSetFor(value.dataset_value(), w, error)) return false;
        out = w.SerializeAsString();
        return true;
    }
    if (t == v1::DATATYPE_TEMPLATE) {
        if (value.kind_case() != v1::SparkplugValue::kTemplateValue) {
            error = "a Template metric takes template_value";
            return false;
        }
        return encodeTemplate(value.template_value(), out, error);
    }
    error = "not an array, DataSet or Template";
    return false;
}

bool decodeValue(uint32_t t, const std::string& bytes, v1::SparkplugValue& out, std::string& error) {
    DecodeScope scope;
    if (isArray(t)) return unpack(t, bytes, *out.mutable_array_value(), error);
    if (t == v1::DATATYPE_DATASET) {
        wire::Payload::DataSet w;
        if (!w.ParseFromString(bytes)) {
            error = "not a DataSet";
            return false;
        }
        dataSetOf(w, *out.mutable_dataset_value());
        return true;
    }
    if (t == v1::DATATYPE_TEMPLATE) return decodeTemplate(bytes, *out.mutable_template_value(), error);
    error = "not an array, DataSet or Template";
    return false;
}

} // namespace sparkplug_codec

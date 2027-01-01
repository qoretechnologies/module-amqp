/* -*- mode: c++; indent-tabs-mode: nil -*- */
/** @file QoreAmqpHelper.cpp AMQP utility function implementations */
/*
    Qore amqp module

    Copyright (C) 2026 Qore Technologies, s.r.o.

    Permission is hereby granted, free of charge, to any person obtaining a
    copy of this software and associated documentation files (the "Software"),
    to deal in the Software without restriction, including without limitation
    the rights to use, copy, modify, merge, publish, distribute, sublicense,
    and/or sell copies of the Software, and to permit persons to whom the
    Software is furnished to do so, subject to the following conditions:

    The above copyright notice and this permission notice shall be included in
    all copies or substantial portions of the Software.

    THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
    IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
    FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
    AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
    LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
    FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
    DEALINGS IN THE SOFTWARE.
*/

#include "QoreAmqpHelper.h"

#include <proton/codec/decoder.hpp>
#include <proton/codec/encoder.hpp>

#include <arpa/inet.h>

#include <algorithm>
#include <cctype>

QoreValue QoreAmqpHelper::protonToQore(const proton::value& val, ExceptionSink* xsink) {
    if (val.empty()) {
        return QoreValue();
    }

    proton::type_id type = val.type();
    switch (type) {
        case proton::NULL_TYPE:
            return QoreValue();

        case proton::BOOLEAN:
            return QoreValue(proton::get<bool>(val));

        case proton::BYTE:
            return QoreValue((int64)proton::get<int8_t>(val));

        case proton::SHORT:
            return QoreValue((int64)proton::get<int16_t>(val));

        case proton::INT:
            return QoreValue((int64)proton::get<int32_t>(val));

        case proton::LONG:
            return QoreValue((int64)proton::get<int64_t>(val));

        case proton::UBYTE:
            return QoreValue((int64)proton::get<uint8_t>(val));

        case proton::USHORT:
            return QoreValue((int64)proton::get<uint16_t>(val));

        case proton::UINT:
            return QoreValue((int64)proton::get<uint32_t>(val));

        case proton::ULONG:
            return QoreValue((int64)proton::get<uint64_t>(val));

        case proton::FLOAT:
            return QoreValue((double)proton::get<float>(val));

        case proton::DOUBLE:
            return QoreValue(proton::get<double>(val));

        case proton::STRING:
            return new QoreStringNode(proton::get<std::string>(val));

        case proton::SYMBOL:
            return new QoreStringNode(proton::get<proton::symbol>(val));

        case proton::BINARY: {
            proton::binary bin = proton::get<proton::binary>(val);
            return protonBinaryToQore(bin);
        }

        case proton::TIMESTAMP:
            return timestampToDate(proton::get<proton::timestamp>(val));

        case proton::UUID:
            return uuidToString(proton::get<proton::uuid>(val));

        case proton::MAP:
            return protonMapToHash(val, xsink);

        case proton::LIST:
        case proton::ARRAY:
            return protonListToQore(val, xsink);

        case proton::DESCRIBED:
        case proton::CHAR:
        case proton::DECIMAL32:
        case proton::DECIMAL64:
        case proton::DECIMAL128:
        default:
            // For unsupported types, convert to string representation
            return new QoreStringNode(proton::to_string(val));
    }
}

proton::value QoreAmqpHelper::qoreToProton(const QoreValue& val_arg, ExceptionSink* xsink) {
    // A member assigned with the weak reference operator ":=" or the opaque reference operator
    // "@=" is stored in its container as the reference itself, and hashToProtonMap() and
    // listToProton() pass what the container holds straight back here.  Resolve it, or an
    // ordinary convertible value is rejected as an unsupported type.  A weak reference whose
    // target is gone resolves to NOTHING and is handled by the check below.
    const QoreValue val = val_arg.resolveIndirect();
    if (val.isNullOrNothing()) {
        return proton::value();
    }

    switch (val.getType()) {
        case NT_BOOLEAN:
            return proton::value(val.getAsBool());

        case NT_INT:
            return proton::value(val.getAsBigInt());

        case NT_FLOAT:
            return proton::value(val.getAsFloat());

        case NT_STRING: {
            QoreStringValueHelper str(val);
            return proton::value(std::string(str->c_str(), str->size()));
        }

        case NT_BINARY: {
            const BinaryNode* bin = val.get<const BinaryNode>();
            return proton::value(qoreBinaryToProton(bin));
        }

        case NT_DATE: {
            const DateTimeNode* dt = val.get<const DateTimeNode>();
            return proton::value(dateToTimestamp(dt));
        }

        case NT_HASH: {
            const QoreHashNode* hash = val.get<const QoreHashNode>();
            return hashToProtonMap(hash, xsink);
        }

        case NT_LIST: {
            const QoreListNode* list = val.get<const QoreListNode>();
            return listToProton(list, xsink);
        }

        case NT_NUMBER: {
            // Convert Qore number to double for AMQP
            return proton::value(val.getAsFloat());
        }

        default:
            xsink->raiseException("AMQP-TYPE-ERROR", "unsupported Qore type '%s' for AMQP conversion",
                val.getFullTypeName());
            return proton::value();
    }
}

QoreValue QoreAmqpHelper::scalarToQore(const proton::scalar& sc, ExceptionSink* xsink) {
    if (sc.empty()) {
        return QoreValue();
    }

    proton::type_id type = sc.type();
    switch (type) {
        case proton::NULL_TYPE:
            return QoreValue();

        case proton::BOOLEAN:
            return QoreValue(proton::get<bool>(sc));

        case proton::BYTE:
            return QoreValue((int64)proton::get<int8_t>(sc));

        case proton::SHORT:
            return QoreValue((int64)proton::get<int16_t>(sc));

        case proton::INT:
            return QoreValue((int64)proton::get<int32_t>(sc));

        case proton::LONG:
            return QoreValue((int64)proton::get<int64_t>(sc));

        case proton::UBYTE:
            return QoreValue((int64)proton::get<uint8_t>(sc));

        case proton::USHORT:
            return QoreValue((int64)proton::get<uint16_t>(sc));

        case proton::UINT:
            return QoreValue((int64)proton::get<uint32_t>(sc));

        case proton::ULONG:
            return QoreValue((int64)proton::get<uint64_t>(sc));

        case proton::FLOAT:
            return QoreValue((double)proton::get<float>(sc));

        case proton::DOUBLE:
            return QoreValue(proton::get<double>(sc));

        case proton::STRING:
            return new QoreStringNode(proton::get<std::string>(sc));

        case proton::SYMBOL:
            return new QoreStringNode(proton::get<proton::symbol>(sc));

        case proton::BINARY: {
            proton::binary bin = proton::get<proton::binary>(sc);
            return protonBinaryToQore(bin);
        }

        case proton::TIMESTAMP:
            return timestampToDate(proton::get<proton::timestamp>(sc));

        case proton::UUID:
            return uuidToString(proton::get<proton::uuid>(sc));

        default:
            return new QoreStringNode(proton::to_string(sc));
    }
}

QoreValue QoreAmqpHelper::scalarBaseToQore(const proton::scalar_base& sb, ExceptionSink* xsink) {
    if (sb.empty()) {
        return QoreValue();
    }

    proton::type_id type = sb.type();
    switch (type) {
        case proton::NULL_TYPE:
            return QoreValue();

        case proton::BOOLEAN:
            return QoreValue(proton::internal::get<bool>(sb));

        case proton::BYTE:
            return QoreValue((int64)proton::internal::get<int8_t>(sb));

        case proton::SHORT:
            return QoreValue((int64)proton::internal::get<int16_t>(sb));

        case proton::INT:
            return QoreValue((int64)proton::internal::get<int32_t>(sb));

        case proton::LONG:
            return QoreValue((int64)proton::internal::get<int64_t>(sb));

        case proton::UBYTE:
            return QoreValue((int64)proton::internal::get<uint8_t>(sb));

        case proton::USHORT:
            return QoreValue((int64)proton::internal::get<uint16_t>(sb));

        case proton::UINT:
            return QoreValue((int64)proton::internal::get<uint32_t>(sb));

        case proton::ULONG:
            return QoreValue((int64)proton::internal::get<uint64_t>(sb));

        case proton::FLOAT:
            return QoreValue((double)proton::internal::get<float>(sb));

        case proton::DOUBLE:
            return QoreValue(proton::internal::get<double>(sb));

        case proton::STRING:
            return new QoreStringNode(proton::internal::get<std::string>(sb));

        case proton::SYMBOL:
            return new QoreStringNode(proton::internal::get<proton::symbol>(sb));

        case proton::BINARY: {
            proton::binary bin = proton::internal::get<proton::binary>(sb);
            return protonBinaryToQore(bin);
        }

        case proton::TIMESTAMP:
            return timestampToDate(proton::internal::get<proton::timestamp>(sb));

        case proton::UUID:
            return uuidToString(proton::internal::get<proton::uuid>(sb));

        default:
            // Convert to string for unsupported types
            return new QoreStringNode("<unsupported AMQP type>");
    }
}

proton::scalar QoreAmqpHelper::qoreToScalar(const QoreValue& val, ExceptionSink* xsink) {
    if (val.isNullOrNothing()) {
        return proton::scalar();
    }

    switch (val.getType()) {
        case NT_BOOLEAN:
            return proton::scalar(val.getAsBool());

        case NT_INT:
            return proton::scalar(val.getAsBigInt());

        case NT_FLOAT:
            return proton::scalar(val.getAsFloat());

        case NT_STRING: {
            QoreStringValueHelper str(val);
            return proton::scalar(std::string(str->c_str(), str->size()));
        }

        case NT_BINARY: {
            const BinaryNode* bin = val.get<const BinaryNode>();
            return proton::scalar(qoreBinaryToProton(bin));
        }

        case NT_DATE: {
            const DateTimeNode* dt = val.get<const DateTimeNode>();
            return proton::scalar(dateToTimestamp(dt));
        }

        default:
            xsink->raiseException("AMQP-TYPE-ERROR", "unsupported Qore type '%s' for AMQP scalar",
                val.getFullTypeName());
            return proton::scalar();
    }
}

proton::message_id QoreAmqpHelper::qoreToMessageId(const QoreValue& val, ExceptionSink* xsink) {
    if (val.isNullOrNothing()) {
        return proton::message_id();
    }

    switch (val.getType()) {
        case NT_INT: {
            // message_id only accepts uint64_t for integers
            return proton::message_id(static_cast<uint64_t>(val.getAsBigInt()));
        }

        case NT_STRING: {
            QoreStringValueHelper str(val);
            return proton::message_id(std::string(str->c_str(), str->size()));
        }

        case NT_BINARY: {
            const BinaryNode* bin = val.get<const BinaryNode>();
            return proton::message_id(qoreBinaryToProton(bin));
        }

        default:
            xsink->raiseException("AMQP-TYPE-ERROR",
                "unsupported Qore type '%s' for AMQP message_id (expected string, int, or binary)",
                val.getFullTypeName());
            return proton::message_id();
    }
}

QoreHashNode* QoreAmqpHelper::protonMapToHash(const proton::value& val, ExceptionSink* xsink) {
    ReferenceHolder<QoreHashNode> hash(new QoreHashNode(autoTypeInfo), xsink);

    try {
        proton::codec::decoder d(val);
        proton::codec::start s;
        d >> s;

        for (uint32_t i = 0; i < s.size / 2; ++i) {
            proton::value key;
            proton::value value;
            d >> key >> value;

            std::string key_str;
            if (key.type() == proton::STRING) {
                key_str = proton::get<std::string>(key);
            } else if (key.type() == proton::SYMBOL) {
                key_str = proton::get<proton::symbol>(key);
            } else {
                key_str = proton::to_string(key);
            }

            QoreValue qv = protonToQore(value, xsink);
            if (*xsink) {
                return nullptr;
            }
            hash->setKeyValue(key_str.c_str(), qv, xsink);
            if (*xsink) {
                return nullptr;
            }
        }
    } catch (const std::exception& e) {
        xsink->raiseException("AMQP-DECODE-ERROR", "failed to decode AMQP map: %s", e.what());
        return nullptr;
    }

    return hash.release();
}

proton::value QoreAmqpHelper::hashToProtonMap(const QoreHashNode* hash, ExceptionSink* xsink) {
    try {
        proton::value result;
        proton::codec::encoder enc(result);
        enc << proton::codec::start::map();

        ConstHashIterator hi(hash);
        while (hi.next()) {
            enc << std::string(hi.getKey());
            proton::value pv = qoreToProton(hi.get(), xsink);
            if (*xsink) {
                return proton::value();
            }
            enc << pv;
        }

        enc << proton::codec::finish();
        return result;
    } catch (const std::exception& e) {
        xsink->raiseException("AMQP-ENCODE-ERROR", "failed to encode AMQP map: %s", e.what());
        return proton::value();
    }
}

QoreListNode* QoreAmqpHelper::protonListToQore(const proton::value& val, ExceptionSink* xsink) {
    ReferenceHolder<QoreListNode> list(new QoreListNode(autoTypeInfo), xsink);

    try {
        proton::codec::decoder d(val);
        proton::codec::start s;
        d >> s;

        for (uint32_t i = 0; i < s.size; ++i) {
            proton::value elem;
            d >> elem;

            QoreValue qv = protonToQore(elem, xsink);
            if (*xsink) {
                return nullptr;
            }
            list->push(qv, xsink);
            if (*xsink) {
                return nullptr;
            }
        }
    } catch (const std::exception& e) {
        xsink->raiseException("AMQP-DECODE-ERROR", "failed to decode AMQP list: %s", e.what());
        return nullptr;
    }

    return list.release();
}

proton::value QoreAmqpHelper::listToProton(const QoreListNode* list, ExceptionSink* xsink) {
    try {
        proton::value result;
        proton::codec::encoder enc(result);
        enc << proton::codec::start::list();

        for (size_t i = 0; i < list->size(); ++i) {
            proton::value pv = qoreToProton(list->retrieveEntry(i), xsink);
            if (*xsink) {
                return proton::value();
            }
            enc << pv;
        }

        enc << proton::codec::finish();
        return result;
    } catch (const std::exception& e) {
        xsink->raiseException("AMQP-ENCODE-ERROR", "failed to encode AMQP list: %s", e.what());
        return proton::value();
    }
}

DateTimeNode* QoreAmqpHelper::timestampToDate(proton::timestamp ts) {
    int64 ms = ts.milliseconds();
    int64 secs = ms / 1000;
    int us = static_cast<int>((ms % 1000) * 1000);
    return DateTimeNode::makeAbsolute(0, secs, us);
}

proton::timestamp QoreAmqpHelper::dateToTimestamp(const DateTimeNode* dt) {
    int64 epoch_secs = dt->getEpochSecondsUTC();
    int us = dt->getMicrosecond();
    int64 ms = epoch_secs * 1000 + us / 1000;
    return proton::timestamp(ms);
}

BinaryNode* QoreAmqpHelper::protonBinaryToQore(const proton::binary& bin) {
    BinaryNode* node = new BinaryNode;
    if (!bin.empty()) {
        node->append(bin.data(), bin.size());
    }
    return node;
}

proton::binary QoreAmqpHelper::qoreBinaryToProton(const BinaryNode* bin) {
    if (!bin || !bin->size()) {
        return proton::binary();
    }
    const uint8_t* data = reinterpret_cast<const uint8_t*>(bin->getPtr());
    return proton::binary(std::vector<uint8_t>(data, data + bin->size()));
}

QoreStringNode* QoreAmqpHelper::uuidToString(const proton::uuid& uuid) {
    // Format as standard UUID: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
    QoreStringNode* str = new QoreStringNode;
    str->sprintf("%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
        uuid[0], uuid[1], uuid[2], uuid[3],
        uuid[4], uuid[5],
        uuid[6], uuid[7],
        uuid[8], uuid[9],
        uuid[10], uuid[11], uuid[12], uuid[13], uuid[14], uuid[15]);
    return str;
}

QoreHashNode* QoreAmqpHelper::propertyMapToHash(const proton::message::property_map& pm,
        ExceptionSink* xsink) {
    if (pm.empty()) {
        return nullptr;
    }
    // Decode the property map value (same approach as annotationMapToHash)
    const proton::value& val = const_cast<proton::message::property_map&>(pm).value();
    return protonMapToHash(val, xsink);
}

QoreHashNode* QoreAmqpHelper::annotationMapToHash(const proton::message::annotation_map& am,
        ExceptionSink* xsink) {
    if (am.empty()) {
        return nullptr;
    }
    // Decode the annotation map value manually since proton::map has no iterators
    const proton::value& val = const_cast<proton::message::annotation_map&>(am).value();
    return protonMapToHash(val, xsink);
}

std::string QoreAmqpHelper::formatError(const std::string& prefix, const std::string& msg) {
    return prefix + ": " + msg;
}

namespace {

int hexDigitValue(unsigned char c) {
    if (c >= '0' && c <= '9') {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
        return 10 + (c - 'a');
    }
    if (c >= 'A' && c <= 'F') {
        return 10 + (c - 'A');
    }
    return -1;
}

bool percentDecodeUserinfo(const std::string& raw, std::string& out, std::string& err) {
    out.clear();
    out.reserve(raw.size());
    for (size_t i = 0; i < raw.size(); ++i) {
        unsigned char c = static_cast<unsigned char>(raw[i]);
        if (c == '%') {
            if (i + 2 >= raw.size()) {
                err = "invalid AMQP URL: truncated percent-encoding in userinfo";
                return false;
            }
            int hi = hexDigitValue(static_cast<unsigned char>(raw[i + 1]));
            int lo = hexDigitValue(static_cast<unsigned char>(raw[i + 2]));
            if (hi < 0 || lo < 0) {
                err = "invalid AMQP URL: malformed percent-encoding in userinfo";
                return false;
            }
            unsigned char decoded = static_cast<unsigned char>((hi << 4) | lo);
            if (decoded == 0) {
                err = "invalid AMQP URL: percent-encoded NUL byte in userinfo";
                return false;
            }
            out.push_back(static_cast<char>(decoded));
            i += 2;
        } else if (c <= 0x20 || c == 0x7f) {
            err = "invalid AMQP URL: contains control character or whitespace";
            return false;
        } else if (c == '/' || c == '?' || c == '#' || c == '@') {
            err = "invalid AMQP URL: illegal character in userinfo";
            return false;
        } else {
            // Accept every other byte in userinfo (including non-RFC-3986 ASCII characters
            // such as ^, |, ", {, }, [, ] and UTF-8 sequences): user and password are decoded
            // here and passed to Proton as explicit connection options, never re-parsed by Proton.
            out.push_back(static_cast<char>(c));
        }
    }
    return true;
}

bool parseStrictPort(const std::string& port_str, int& port, std::string& err) {
    if (port_str.empty()) {
        // RFC 3986 section 3.2.3: an empty port uses the scheme default port
        return true;
    }
    unsigned long val = 0;
    for (unsigned char c : port_str) {
        if (c < '0' || c > '9') {
            err = "invalid AMQP URL: port must be a numeric TCP port (1-65535)";
            return false;
        }
        val = val * 10 + static_cast<unsigned long>(c - '0');
        if (val > 65535) {
            err = "invalid AMQP URL: port out of range (must be 1-65535)";
            return false;
        }
    }
    if (val == 0) {
        err = "invalid AMQP URL: port out of range (must be 1-65535)";
        return false;
    }
    port = static_cast<int>(val);
    return true;
}

} // anonymous namespace

bool QoreAmqpHelper::parseUrlStrict(const std::string& url, QoreAmqpParsedUrl& out,
        std::string& err) {
    out = QoreAmqpParsedUrl{};
    err.clear();

    if (url.empty()) {
        err = "empty 'url' option";
        return false;
    }

    // Reject NUL, ASCII control characters (0x00-0x1f, 0x7f), and space (0x20) anywhere in the URL;
    // non-ASCII bytes are checked specifically on the host so UTF-8 credentials remain valid
    for (unsigned char c : url) {
        if (c <= 0x20 || c == 0x7f) {
            err = "invalid AMQP URL: contains control character or whitespace";
            return false;
        }
    }

    // Scheme must be strictly "amqp://" or "amqps://" (case-insensitive per RFC 3986)
    size_t scheme_end = url.find("://");
    if (scheme_end == std::string::npos) {
        err = "invalid URL scheme: expected 'amqp://' or 'amqps://'";
        return false;
    }

    std::string scheme = url.substr(0, scheme_end);
    std::transform(scheme.begin(), scheme.end(), scheme.begin(),
        [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    if (scheme == "amqp") {
        out.tls = false;
        out.port = 5672;
    } else if (scheme == "amqps") {
        out.tls = true;
        out.port = 5671;
    } else {
        err = "invalid URL scheme: expected 'amqp://' or 'amqps://'";
        return false;
    }

    // RFC 3986 section 3.2: authority ends at the first '/', '?', '#', or end of string
    size_t auth_start = scheme_end + 3;
    size_t auth_end = url.find_first_of("/?#", auth_start);
    if (auth_end == std::string::npos) {
        auth_end = url.size();
    }

    std::string authority = url.substr(auth_start, auth_end - auth_start);
    if (authority.empty()) {
        err = "invalid AMQP URL: missing host";
        return false;
    }

    // Reject multiple '@' characters in authority (raw '@' is forbidden in userinfo and host)
    size_t first_at = authority.find('@');
    size_t last_at = authority.rfind('@');
    if (first_at != last_at) {
        err = "invalid AMQP URL: multiple '@' characters in authority";
        return false;
    }

    std::string hostport;
    if (first_at != std::string::npos) {
        std::string raw_userinfo = authority.substr(0, first_at);
        hostport = authority.substr(first_at + 1);

        size_t colon = raw_userinfo.find(':');
        if (colon != std::string::npos) {
            if (!percentDecodeUserinfo(raw_userinfo.substr(0, colon), out.user, err)) {
                return false;
            }
            if (!percentDecodeUserinfo(raw_userinfo.substr(colon + 1), out.password, err)) {
                return false;
            }
        } else {
            if (!percentDecodeUserinfo(raw_userinfo, out.user, err)) {
                return false;
            }
        }
    } else {
        hostport = authority;
    }

    if (hostport.empty()) {
        err = "invalid AMQP URL: missing host";
        return false;
    }

    // Parse host and optional port
    if (hostport[0] == '[') {
        size_t bracket_end = hostport.find(']');
        if (bracket_end == std::string::npos) {
            err = "invalid AMQP URL: unclosed '[' in IPv6 host literal";
            return false;
        }
        std::string raw_host = hostport.substr(1, bracket_end - 1);
        if (raw_host.empty()) {
            err = "invalid AMQP URL: empty IPv6 host literal";
            return false;
        }
        // A zone ID is no part of the address that is connected, so it is refused. The host text is not
        // percent-decoded, so an encoded "%25" carries a literal '%' here and is caught by the same check.
        if (raw_host.find('%') != std::string::npos) {
            err = "invalid AMQP URL: IPv6 zone ID is not allowed in the host literal";
            return false;
        }
        struct in6_addr in6;
        if (inet_pton(AF_INET6, raw_host.c_str(), &in6) != 1) {
            err = "invalid AMQP URL: malformed IPv6 address literal";
            return false;
        }
        char canonical_v6[INET6_ADDRSTRLEN];
        if (!inet_ntop(AF_INET6, &in6, canonical_v6, sizeof(canonical_v6))) {
            err = "invalid AMQP URL: failed to format IPv6 address literal";
            return false;
        }
        std::string after = hostport.substr(bracket_end + 1);
        if (!after.empty()) {
            if (after[0] != ':') {
                err = "invalid AMQP URL: unexpected characters after IPv6 address literal";
                return false;
            }
            if (!parseStrictPort(after.substr(1), out.port, err)) {
                return false;
            }
        }
        out.ipv6 = true;
        out.host = canonical_v6;
    } else {
        if (hostport.find_first_of("[]") != std::string::npos) {
            err = "invalid AMQP URL: unexpected bracket in host";
            return false;
        }
        size_t colon_pos = hostport.find(':');
        std::string raw_host;
        if (colon_pos != std::string::npos) {
            if (hostport.find(':', colon_pos + 1) != std::string::npos) {
                err = "invalid AMQP URL: multiple ':' characters in host/port";
                return false;
            }
            raw_host = hostport.substr(0, colon_pos);
            if (!parseStrictPort(hostport.substr(colon_pos + 1), out.port, err)) {
                return false;
            }
        } else {
            raw_host = hostport;
        }

        if (raw_host.empty()) {
            err = "invalid AMQP URL: missing host";
            return false;
        }

        // Restrict non-IPv6 hosts to safe ASCII hostname / IPv4 characters so Proton and
        // getaddrinfo() cannot split or decode the host differently
        for (unsigned char c : raw_host) {
            if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_')) {
                if (c >= 0x80) {
                    err = "invalid AMQP URL: non-ASCII byte in host (use punycode xn-- form)";
                } else {
                    err = "invalid AMQP URL: illegal character in host";
                }
                return false;
            }
        }
        out.ipv6 = false;
        out.host = raw_host;
    }

    // Reconstruct canonical URL containing only scheme, host, and numeric port
    out.connect_url = out.tls ? "amqps://" : "amqp://";
    if (out.ipv6) {
        out.connect_url += '[';
        out.connect_url += out.host;
        out.connect_url += ']';
    } else {
        out.connect_url += out.host;
    }
    out.connect_url += ':';
    out.connect_url += std::to_string(out.port);
    return true;
}

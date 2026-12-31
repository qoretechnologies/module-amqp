/* -*- mode: c++; indent-tabs-mode: nil -*- */
/** @file QoreAmqpConnection.cpp QoreAmqpConnection implementation */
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

#include "QoreAmqpConnection.h"

#include <proton/container.hpp>
#include <proton/connection_options.hpp>
#include <proton/uuid.hpp>
#include <proton/source_options.hpp>
#include <proton/target_options.hpp>
#include <proton/receiver_options.hpp>
#include <proton/sender_options.hpp>
#include <proton/ssl.hpp>
#include <proton/sasl.hpp>
#include <proton/error_condition.hpp>
#include <proton/transport.hpp>
#include <proton/message.hpp>

#include <proton/message.h>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstring>
#include <future>
#include <sstream>
#include <iomanip>

#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>

// --- Proton C/C++ interop helper ---
// Proton C++ types store the underlying C pointer as their first (or only) data member.
// Polymorphic types (sender, receiver, connection) have a vtable pointer before the
// data, so the C pointer is at offset sizeof(void*). Non-polymorphic types (tracker,
// transfer, message) store the C pointer at offset 0.
//
// Compile-time verification: object<T> is 8 bytes (just a pointer).
// Polymorphic types add vtable + possibly extra fields.
static_assert(sizeof(proton::internal::object<pn_link_t>) == sizeof(void*),
    "Unexpected proton::internal::object size — proton_unwrap offset may be wrong");

template <typename CType, typename CppType>
CType* proton_unwrap(const CppType& obj) {
    CType* ptr;
    constexpr size_t offset = std::is_polymorphic_v<CppType> ? sizeof(void*) : 0;
    std::memcpy(&ptr, reinterpret_cast<const char*>(&obj) + offset, sizeof(ptr));
    return ptr;
}

// --- Helpers for management response parsing ---

namespace {

// Safely get a string from a Qore hash, empty if missing
std::string getStringVal(const QoreHashNode* h, const char* key) {
    QoreValue v = h->getKeyValue(key);
    if (v.isNullOrNothing()) {
        return {};
    }
    if (v.getType() == NT_STRING) {
        QoreStringValueHelper str(v);
        return std::string(str->c_str(), str->size());
    }
    QoreStringValueHelper str(v);
    return std::string(str->c_str(), str->size());
}

// Try multiple key names, return first found int
int64 getIntMulti(const QoreHashNode* h, std::initializer_list<const char*> keys, int64 def = 0) {
    for (const char* key : keys) {
        QoreValue v = h->getKeyValue(key);
        if (!v.isNullOrNothing()) {
            return v.getAsBigInt();
        }
    }
    return def;
}

// Safely get a bool from a Qore hash
bool getBoolVal(const QoreHashNode* h, const char* key, bool def = false) {
    QoreValue v = h->getKeyValue(key);
    if (v.isNullOrNothing()) {
        return def;
    }
    return v.getAsBool();
}

// Extract routing type string from a hash (handles both "routingType" and "routingTypes" list)
std::string getRoutingType(const QoreHashNode* h) {
    std::string rt = getStringVal(h, "routingType");
    if (rt.empty()) {
        QoreValue rt_val = h->getKeyValue("routingTypes");
        if (!rt_val.isNullOrNothing() && rt_val.getType() == NT_LIST) {
            const QoreListNode* rt_list = rt_val.get<const QoreListNode>();
            if (rt_list->size() > 0) {
                QoreValue first = rt_list->retrieveEntry(0);
                if (first.getType() == NT_STRING) {
                    QoreStringValueHelper str(first);
                    rt.assign(str->c_str(), str->size());
                }
            }
        }
    }
    std::transform(rt.begin(), rt.end(), rt.begin(), ::tolower);
    if (rt.empty()) {
        rt = "anycast";
    }
    return rt;
}

// Build an AmqpAddressInfo hash from a raw attribute map
QoreHashNode* buildAddressInfo(const QoreHashNode* entity, ExceptionSink* xsink) {
    ReferenceHolder<QoreHashNode> info(new QoreHashNode(hashdeclAmqpAddressInfo, xsink), xsink);
    info->setKeyValue("name", new QoreStringNode(getStringVal(entity, "name")), xsink);
    info->setKeyValue("routing_type", new QoreStringNode(getRoutingType(entity)), xsink);
    info->setKeyValue("queue_count", getIntMulti(entity, {"queueCount", "queue_count"}), xsink);
    info->setKeyValue("message_count", getIntMulti(entity, {"messageCount", "message_count", "messages"}), xsink);
    if (*xsink) {
        return nullptr;
    }
    return info.release();
}

// Build an AmqpQueueInfo hash from a raw attribute map
QoreHashNode* buildQueueInfo(const QoreHashNode* entity, ExceptionSink* xsink) {
    ReferenceHolder<QoreHashNode> info(new QoreHashNode(hashdeclAmqpQueueInfo, xsink), xsink);
    info->setKeyValue("name", new QoreStringNode(getStringVal(entity, "name")), xsink);
    info->setKeyValue("address", new QoreStringNode(getStringVal(entity, "address")), xsink);
    info->setKeyValue("routing_type", new QoreStringNode(getRoutingType(entity)), xsink);
    info->setKeyValue("durable", getBoolVal(entity, "durable"), xsink);
    info->setKeyValue("message_count", getIntMulti(entity, {"messageCount", "message_count", "messages"}), xsink);
    info->setKeyValue("consumer_count", getIntMulti(entity, {"consumerCount", "consumer_count", "consumers"}), xsink);

    std::string filter = getStringVal(entity, "filterString");
    if (!filter.empty()) {
        info->setKeyValue("filter", new QoreStringNode(filter), xsink);
    }
    if (*xsink) {
        return nullptr;
    }
    return info.release();
}

// Parse a management QUERY response body — supports row format (list of maps)
// and raw hash (single entity). Returns entities found.
template <typename BuildFn>
QoreListNode* parseQueryResponse(const QoreHashNode* result, const TypedHashDecl* decl,
        BuildFn build_fn, ExceptionSink* xsink) {
    ReferenceHolder<QoreListNode> list(new QoreListNode(decl->getTypeInfo()), xsink);

    // Check for "body" key wrapping a list (row format)
    QoreValue body_val = result->getKeyValue("body");
    if (!body_val.isNullOrNothing() && body_val.getType() == NT_LIST) {
        const QoreListNode* body_list = body_val.get<const QoreListNode>();
        for (size_t i = 0; i < body_list->size(); ++i) {
            QoreValue elem = body_list->retrieveEntry(i);
            if (elem.getType() != NT_HASH) {
                continue;
            }
            QoreHashNode* info = build_fn(elem.get<const QoreHashNode>(), xsink);
            if (*xsink) {
                return nullptr;
            }
            if (info) {
                list->push(info, xsink);
            }
        }
        return list.release();
    }

    // Check if the result itself is a single entity (has a "name" key)
    QoreValue name_val = result->getKeyValue("name");
    if (!name_val.isNullOrNothing() && name_val.getType() == NT_STRING) {
        QoreHashNode* info = build_fn(result, xsink);
        if (*xsink) {
            return nullptr;
        }
        if (info) {
            list->push(info, xsink);
        }
    }
    // else: unrecognized format, return empty list

    return list.release();
}

} // anonymous namespace

// --- Handler implementation ---

void QoreAmqpConnection::Handler::on_container_startImpl(proton::container& c) {
    if (conn_.closing_.load()) {
        std::lock_guard<std::mutex> lock(conn_.container_op_mutex_);
        conn_.container_start_state_ = ContainerStartState::Skipped;
        conn_.container_op_cv_.notify_all();
        return;
    }

    proton::connection_options co;

    // SASL: explicit options override URL credentials; Proton receives only the
    // canonical scheme://host:port URL so it never re-parses userinfo
    if (!conn_.sasl_username_.empty()) {
        co.user(conn_.sasl_username_);
        co.password(conn_.sasl_password_);
    } else {
        if (!conn_.parsed_url_.user.empty()) {
            co.user(conn_.parsed_url_.user);
        }
        if (!conn_.parsed_url_.password.empty()) {
            co.password(conn_.parsed_url_.password);
        }
    }
    if (!conn_.sasl_mechanism_.empty()) {
        co.sasl_allowed_mechs(conn_.sasl_mechanism_);
    } else if (conn_.sandboxed_) {
        bool has_client_cert = conn_.parsed_url_.tls
            && !conn_.ssl_client_cert_.empty() && !conn_.ssl_client_key_.empty();
        co.sasl_allowed_mechs(has_client_cert
            ? "ANONYMOUS PLAIN SCRAM-SHA-1 SCRAM-SHA-256 SCRAM-SHA-512 CRAM-MD5 DIGEST-MD5 XOAUTH2 OAUTHBEARER EXTERNAL"
            : "ANONYMOUS PLAIN SCRAM-SHA-1 SCRAM-SHA-256 SCRAM-SHA-512 CRAM-MD5 DIGEST-MD5 XOAUTH2 OAUTHBEARER");
    }

    // Heartbeat
    if (conn_.heartbeat_ > 0) {
        co.idle_timeout(proton::duration(conn_.heartbeat_ * 1000));
    }

    // Max frame size
    if (conn_.max_frame_size_ > 0) {
        co.max_frame_size(conn_.max_frame_size_);
    }

    // Virtual host: when a sandbox policy is active and Proton connects using checked IP
    // literal(s), preserve the original URL hostname as virtual_host so AMQP open.hostname,
    // TLS SNI, and TLS peer-name verification continue to use the configured host name
    if (!conn_.virtual_host_.empty()) {
        co.virtual_host(conn_.virtual_host_);
    } else if (conn_.connect_sandbox_) {
        co.virtual_host(conn_.parsed_url_.host);
    }

    // Container ID: always set from container_id_ (user-provided or generated once in the
    // constructor) so every reconnect keeps the same AMQP container identity for durable subscriptions
    if (!conn_.container_id_.empty()) {
        co.container_id(conn_.container_id_);
    }

    // Reconnection and multi-address failover are driven by our own cancellable loop in
    // container_thread_ rather than Proton's reconnect_options: Proton's setup_reconnect()
    // arms pn_proactor_set_timeout() and discards the timer handle, and container::stop()
    // does not cancel proactor timeouts, which would otherwise block close() and
    // ~QoreAmqpConnection() for the full backoff delay (qore#9873).

    // Apply the configured trust and client identity before the transport is opened.
    if (conn_.parsed_url_.tls) {
        auto verify = conn_.ssl_verify_ ? proton::ssl::VERIFY_PEER_NAME : proton::ssl::ANONYMOUS_PEER;
        if (!conn_.ssl_client_cert_.empty()) {
            proton::ssl_certificate identity(conn_.ssl_client_cert_, conn_.ssl_client_key_);
            co.ssl_client_options(proton::ssl_client_options(identity, conn_.ssl_ca_cert_, verify));
        } else if (!conn_.ssl_ca_cert_.empty()) {
            co.ssl_client_options(proton::ssl_client_options(conn_.ssl_ca_cert_, verify));
        } else {
            co.ssl_client_options(proton::ssl_client_options(verify));
        }
    }

    {
        std::lock_guard<std::mutex> lock(conn_.container_op_mutex_);
        if (conn_.closing_.load()) {
            conn_.container_start_state_ = ContainerStartState::Skipped;
            conn_.container_op_cv_.notify_all();
            return;
        }
        conn_.container_start_state_ = ContainerStartState::Starting;
    }
    struct FinishStartGuard {
        QoreAmqpConnection& conn;
        ~FinishStartGuard() {
            std::lock_guard<std::mutex> lock(conn.container_op_mutex_);
            conn.container_start_state_ = ContainerStartState::Started;
            conn.container_op_cv_.notify_all();
        }
    } finish_start_guard{conn_};

    proton::connection opened = c.connect(conn_.current_connect_url_, co);
    bool should_stop = false;
    {
        std::lock_guard<std::mutex> lock(conn_.wq_mutex_);
        if (conn_.closing_.load()) {
            should_stop = true;
        } else {
            conn_.connection_ = opened;
            conn_.conn_wq_ = &conn_.connection_.work_queue();
        }
    }
    if (should_stop) {
        try {
            opened.close();
        } catch (...) {}
        try {
            c.stop();
        } catch (...) {}
    }
}

void QoreAmqpConnection::Handler::on_connection_openImpl(proton::connection& c) {
    bool is_reconnect = conn_.was_connected_;
    bool should_close = false;
    conn_.disconnected_event_pushed_ = false;
    {
        std::lock_guard<std::mutex> lock(conn_.wq_mutex_);
        if (conn_.closing_.load()) {
            conn_.work_queue_ = nullptr;
            conn_.transport_live_ = false;
            conn_.connected_ = false;
            should_close = true;
        } else {
            conn_.connection_ = c;
            conn_.work_queue_ = &c.work_queue();
            conn_.conn_wq_ = &c.work_queue();
            conn_.transport_live_ = true;
            conn_.connected_ = true;
        }
    }
    if (should_close) {
        c.close();
        return;
    }
    conn_.was_connected_ = true;
    conn_.run_opened_ = true;
    conn_.sandbox_reconnect_idx_ = 0;
    auto now = std::chrono::system_clock::now();
    conn_.connected_since_epoch_us_ = std::chrono::duration_cast<std::chrono::microseconds>(
        now.time_since_epoch()).count();

    if (is_reconnect) {
        conn_.pushEvent("amqp-reconnected");

        // the transaction coordinator and the management links are created again when needed
        conn_.txn_coordinator_link_ = nullptr;
        conn_.mgmt_initialized_ = false;
        conn_.mgmt_receiver_name_.clear();
        {
            std::lock_guard<std::mutex> lock(conn_.recv_mutex_);
            conn_.mgmt_reply_address_.clear();
        }

        // Recover links with their original names and options if auto_recover_links_ is enabled
        if (conn_.auto_recover_links_) {
            std::lock_guard<std::mutex> reg_lock(conn_.registry_mutex_);
            for (const auto& info : conn_.link_registry_) {
                try {
                    if (info.is_sender) {
                        proton::sender_options so;
                        if (!info.name.empty()) {
                            so.name(info.name);
                        }
                        proton::target_options to;
                        to.address(info.address);
                        so.target(to);
                        proton::sender s = conn_.connection_.open_sender(info.address, so);
                        conn_.senders_[s.name()] = s;
                        std::lock_guard<std::mutex> lock(conn_.links_mutex_);
                        conn_.sender_names_.insert(s.name());
                    } else if (info.is_durable) {
                        proton::receiver_options ro;
                        proton::source_options so;
                        so.address(info.address);
                        so.durability_mode(proton::source::UNSETTLED_STATE);
                        so.expiry_policy(proton::source::NEVER);
                        if (!info.selector.empty()) {
                            proton::source::filter_map fm;
                            proton::symbol filter_key("selector");
                            proton::value filter_value;
                            proton::codec::encoder enc(filter_value);
                            enc << proton::codec::start::described()
                                << proton::symbol("apache.org:selector-filter:string")
                                << info.selector
                                << proton::codec::finish();
                            fm.put(filter_key, filter_value);
                            so.filters(fm);
                        }
                        ro.source(so);
                        ro.auto_accept(false);
                        ro.name(info.subscription_name);
                        proton::receiver r = conn_.connection_.open_receiver(info.address, ro);
                        conn_.applyReceiverMaxMessageSize(r);
                        conn_.receivers_[r.name()] = r;
                        std::lock_guard<std::mutex> lock(conn_.links_mutex_);
                        conn_.receiver_names_.insert(r.name());
                    } else {
                        proton::receiver_options ro;
                        proton::source_options so;
                        so.address(info.address);
                        if (info.shared || info.global) {
                            std::vector<proton::symbol> caps;
                            if (info.shared) {
                                caps.push_back(proton::symbol("shared"));
                            }
                            if (info.global) {
                                caps.push_back(proton::symbol("global"));
                            }
                            so.capabilities(caps);
                        }
                        if (!info.selector.empty()) {
                            proton::source::filter_map fm;
                            proton::symbol filter_key("selector");
                            proton::value filter_value;
                            proton::codec::encoder enc(filter_value);
                            enc << proton::codec::start::described()
                                << proton::symbol("apache.org:selector-filter:string")
                                << info.selector
                                << proton::codec::finish();
                            fm.put(filter_key, filter_value);
                            so.filters(fm);
                        }
                        if (info.credit_window > 0) {
                            ro.credit_window(info.credit_window);
                        }
                        ro.auto_accept(info.auto_accept);
                        ro.source(so);
                        if (!info.name.empty()) {
                            ro.name(info.name);
                        }
                        proton::receiver r = conn_.connection_.open_receiver(info.address, ro);
                        conn_.applyReceiverMaxMessageSize(r);
                        conn_.receivers_[r.name()] = r;
                        std::lock_guard<std::mutex> lock(conn_.links_mutex_);
                        conn_.receiver_names_.insert(r.name());
                    }
                } catch (...) {
                    // Best-effort recovery — don't fail the reconnect
                }
            }
        }
    } else {
        conn_.pushEvent("amqp-connected");
    }

    std::lock_guard<std::mutex> lock(conn_.connect_mutex_);
    conn_.connect_error_.clear();
    conn_.connect_cv_.broadcast();
}

void QoreAmqpConnection::Handler::on_connection_closeImpl(proton::connection& c) {
    {
        std::lock_guard<std::mutex> lock(conn_.wq_mutex_);
        conn_.work_queue_ = nullptr;
        conn_.transport_live_ = false;
        conn_.connected_ = false;
    }
    conn_.connected_since_epoch_us_ = 0;
    if (c.error().empty() && !conn_.run_connection_error_ && !conn_.run_transport_error_
            && !conn_.closing_.load()) {
        // Peer closed the AMQP connection cleanly without an error: final, do not reconnect
        conn_.run_clean_remote_close_ = true;
    }
    if (!conn_.disconnected_event_pushed_) {
        conn_.disconnected_event_pushed_ = true;
        conn_.pushEvent("amqp-disconnected");
    }

    // Wake up any waiting receivers, senders, attach, and transaction waiters
    {
        std::lock_guard<std::mutex> lock(conn_.recv_mutex_);
        conn_.recv_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.send_mutex_);
        conn_.send_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.attach_mutex_);
        conn_.attach_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
        conn_.txn_cv_.broadcast();
    }
    if (!conn_.suppress_connect_error_ || conn_.run_clean_remote_close_ || conn_.run_terminal_error_) {
        std::lock_guard<std::mutex> lock(conn_.connect_mutex_);
        conn_.connect_cv_.broadcast();
    }
}

void QoreAmqpConnection::Handler::on_connection_errorImpl(proton::connection& c) {
    std::string err_name = c.error().name();
    std::string err = c.error().what();
    conn_.run_connection_error_ = true;
    // Only amqp:connection:forced is a retryable remote connection error; other AMQP connection
    // errors (such as amqp:not-allowed or amqp:unauthorized-access) are terminal and do not reconnect
    if (!err_name.empty() && err_name != "amqp:connection:forced") {
        conn_.run_terminal_error_ = true;
    }
    conn_.connected_ = false;
    conn_.last_transport_error_ = err;
    conn_.pushEvent("amqp-error", err);

    if (!conn_.suppress_connect_error_ || conn_.run_terminal_error_) {
        std::lock_guard<std::mutex> lock(conn_.connect_mutex_);
        if (conn_.connect_error_.empty()) {
            conn_.connect_error_ = err;
        }
        conn_.connect_cv_.broadcast();
    }
    // Wake up waiters
    {
        std::lock_guard<std::mutex> lock(conn_.recv_mutex_);
        conn_.recv_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.send_mutex_);
        conn_.send_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.attach_mutex_);
        conn_.attach_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
        conn_.txn_cv_.broadcast();
    }
}

void QoreAmqpConnection::Handler::on_sender_openImpl(proton::sender& s) {
    // Cache the session for later coordinator creation
    // pn_event_link gives us the raw C pointer without proton_unwrap
    if (!conn_.cached_session_) {
        pn_link_t* link = proton_unwrap<pn_link_t>(s);
        if (link) {
            conn_.cached_session_ = pn_link_session(link);
        }
    }
}

void QoreAmqpConnection::Handler::on_receiver_openImpl(proton::receiver& r) {
    if (!conn_.cached_session_) {
        pn_link_t* link = proton_unwrap<pn_link_t>(r);
        if (link) {
            conn_.cached_session_ = pn_link_session(link);
        }
    }
    if (!conn_.mgmt_receiver_name_.empty() && r.name() == conn_.mgmt_receiver_name_) {
        // the broker has assigned the address of the dynamic reply receiver
        std::lock_guard<std::mutex> lock(conn_.recv_mutex_);
        conn_.mgmt_reply_address_ = r.source().address();
        conn_.recv_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.attach_mutex_);
        conn_.attached_receivers_.insert(r.name());
    }
    conn_.attach_cv_.broadcast();
}

void QoreAmqpConnection::Handler::on_sender_closeImpl(proton::sender& s) {
    pn_link_t* link = proton_unwrap<pn_link_t>(s);
    if (link == conn_.txn_coordinator_link_) {
        std::string err = s.error().what();
        std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
        conn_.txn_error_ = "coordinator closed by broker: " + err;
        conn_.txn_coordinator_ready_ = true;  // unblock the wait
        conn_.txn_cv_.broadcast();
    }
}

void QoreAmqpConnection::Handler::on_sender_errorImpl(proton::sender& s) {
    pn_link_t* link = proton_unwrap<pn_link_t>(s);
    if (link == conn_.txn_coordinator_link_) {
        std::string err = s.error().what();
        std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
        conn_.txn_error_ = "coordinator error: " + err;
        conn_.txn_coordinator_ready_ = true;
        conn_.txn_cv_.broadcast();
    }
}

void QoreAmqpConnection::Handler::on_sendableImpl(proton::sender& s) {
    // Check if this is the transaction coordinator (compare C link pointers)
    pn_link_t* link = proton_unwrap<pn_link_t>(s);
    if (link == conn_.txn_coordinator_link_) {
        std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
        conn_.txn_coordinator_ready_ = true;
        conn_.txn_cv_.broadcast();
    }
}

void QoreAmqpConnection::Handler::on_messageImpl(proton::delivery& d, proton::message& m) {
    std::string receiver_name = d.receiver().name();
    ++conn_.messages_received_;

    if (conn_.max_message_size_ > 0) {
        std::vector<char> encoded = m.encode();
        if (static_cast<int64>(encoded.size()) > conn_.max_message_size_) {
            ++conn_.errors_;
            if (!d.settled()) {
                d.reject();
            }
            std::string err_desc = "received AMQP message of " + std::to_string(encoded.size())
                + " bytes exceeds maximum allowed size of " + std::to_string(conn_.max_message_size_) + " bytes";
            if (!conn_.mgmt_receiver_name_.empty() && receiver_name == conn_.mgmt_receiver_name_) {
                proton::message_id cid = m.correlation_id();
                if (cid.type() == proton::STRING) {
                    std::string id = proton::get<std::string>(cid);
                    std::lock_guard<std::mutex> lock(conn_.recv_mutex_);
                    if (conn_.mgmt_pending_.count(id)) {
                        conn_.mgmt_reply_errors_[id] = std::move(err_desc);
                        conn_.recv_cv_.broadcast();
                    }
                }
                return;
            }
            ReceivedMessage err_rm;
            err_rm.error_code = "AMQP-MESSAGE-TOO-LARGE";
            err_rm.error_desc = std::move(err_desc);
            {
                std::lock_guard<std::mutex> lock(conn_.recv_mutex_);
                conn_.received_messages_[receiver_name].push(std::move(err_rm));
                conn_.recv_cv_.broadcast();
            }
            return;
        }
    }

    if (!conn_.mgmt_receiver_name_.empty() && receiver_name == conn_.mgmt_receiver_name_) {
        // a management reply is delivered to the request with the message ID that is its correlation ID; a reply to
        // a request that is no longer waiting (it timed out or was cancelled) is dropped
        proton::message_id cid = m.correlation_id();
        if (cid.type() == proton::STRING) {
            std::string id = proton::get<std::string>(cid);
            std::lock_guard<std::mutex> lock(conn_.recv_mutex_);
            if (conn_.mgmt_pending_.count(id)) {
                conn_.mgmt_replies_[id] = m;
                conn_.recv_cv_.broadcast();
            }
        }
        return;
    }

    bool unsettled = !d.settled() && !conn_.isAutoAccept(receiver_name);
    proton::binary tag = conn_.makeDeliveryTag(d, unsettled);
    // Store delivery for later disposition; the delivery itself stays on the event thread. Nobody has to settle a
    // delivery that is settled already, so an entry for it would stay until the connection is lost or closed
    if (unsettled) {
        std::string tag_key = deliveryTagKey(tag);
        conn_.pending_deliveries_[tag_key] = d;
        std::lock_guard<std::mutex> lock(conn_.delivery_mutex_);
        conn_.pending_tags_.insert(tag_key);
    }

    {
        std::lock_guard<std::mutex> lock(conn_.recv_mutex_);
        conn_.received_messages_[receiver_name].push(ReceivedMessage{m, tag, unsettled});
        conn_.recv_cv_.broadcast();
    }
}

void QoreAmqpConnection::Handler::on_tracker_acceptImpl(proton::tracker& t) {
    proton::binary tag = t.tag();
    std::ostringstream oss;
    for (uint8_t b : tag) {
        oss << std::hex << std::setfill('0') << std::setw(2) << static_cast<int>(b);
    }
    std::string tag_key = oss.str();
    {
        std::lock_guard<std::mutex> lock(conn_.send_mutex_);
        auto it = conn_.send_results_.find(tag_key);
        if (it != conn_.send_results_.end()) {
            it->second.done = true;
            it->second.accepted = true;
            ++conn_.messages_sent_;
        }
        conn_.send_cv_.broadcast();
    }
}

void QoreAmqpConnection::Handler::on_tracker_rejectImpl(proton::tracker& t) {
    proton::binary tag = t.tag();
    std::ostringstream oss;
    for (uint8_t b : tag) {
        oss << std::hex << std::setfill('0') << std::setw(2) << static_cast<int>(b);
    }
    std::string tag_key = oss.str();
    {
        std::lock_guard<std::mutex> lock(conn_.send_mutex_);
        auto it = conn_.send_results_.find(tag_key);
        if (it != conn_.send_results_.end()) {
            it->second.done = true;
            it->second.accepted = false;
            it->second.error = "message rejected by broker";
        }
        conn_.send_cv_.broadcast();
    }
}

void QoreAmqpConnection::Handler::on_tracker_settleImpl(proton::tracker& t) {
    // Check if this is a transaction coordinator response (by link pointer)
    proton::sender tracker_sender = t.sender();
    pn_link_t* tracker_link = proton_unwrap<pn_link_t>(tracker_sender);
    if (tracker_link == conn_.txn_coordinator_link_) {
        // Get the pn_delivery_t* directly from the tracker
        pn_delivery_t* dlv = proton_unwrap<pn_delivery_t>(t);
        uint64_t state = pn_delivery_remote_state(dlv);

        if (state == 0x33) {
            // Declared (0x33): extract txn-id from remote disposition data
            pn_disposition_t* disp = pn_delivery_remote(dlv);
            pn_data_t* data = pn_disposition_data(disp);
            bool extracted = false;
            if (data) {
                pn_data_rewind(data);
                // Walk through the data to find a binary value (the txn-id)
                // The format may be: raw binary, or inside a list, or described
                while (pn_data_next(data)) {
                    pn_type_t type = pn_data_type(data);
                    if (type == PN_BINARY) {
                        pn_bytes_t bytes = pn_data_get_binary(data);
                        if (bytes.size > 0) {
                            std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
                            conn_.txn_id_.assign(bytes.start, bytes.start + bytes.size);
                            conn_.txn_declare_done_ = true;
                            conn_.txn_cv_.broadcast();
                            extracted = true;
                            break;
                        }
                    } else if (type == PN_LIST || type == PN_DESCRIBED) {
                        pn_data_enter(data);
                        continue;
                    }
                }
            }
            if (!extracted) {
                // Try getting the delivery tag as fallback txn-id
                pn_delivery_tag_t tag = pn_delivery_tag(dlv);
                if (tag.size > 0) {
                    std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
                    conn_.txn_id_.assign(tag.start, tag.start + tag.size);
                    conn_.txn_declare_done_ = true;
                    conn_.txn_cv_.broadcast();
                    extracted = true;
                }
            }
            if (!extracted) {
                std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
                conn_.txn_error_ = "failed to extract transaction ID from Declared response";
                conn_.txn_declare_done_ = true;
                conn_.txn_cv_.broadcast();
            }
        } else if (state == PN_ACCEPTED) {
            // Discharge accepted (commit/rollback succeeded)
            std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
            conn_.txn_discharge_done_ = true;
            conn_.txn_cv_.broadcast();
        } else if (state == PN_REJECTED) {
            std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
            conn_.txn_error_ = "transaction discharge rejected by broker";
            conn_.txn_discharge_done_ = true;
            conn_.txn_cv_.broadcast();
        } else {
            std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
            std::ostringstream oss;
            oss << "unexpected coordinator response state: 0x"
                << std::hex << state;
            conn_.txn_error_ = oss.str();
            conn_.txn_declare_done_ = true;
            conn_.txn_discharge_done_ = true;
            conn_.txn_cv_.broadcast();
        }
        return;
    }
}

void QoreAmqpConnection::Handler::on_transport_closeImpl(proton::transport& t) {
    bool is_closing = false;
    {
        std::lock_guard<std::mutex> lock(conn_.wq_mutex_);
        conn_.work_queue_ = nullptr;
        conn_.conn_wq_ = nullptr;
        conn_.transport_live_ = false;
        conn_.connected_ = false;
        is_closing = conn_.closing_.load();
    }
    conn_.connected_since_epoch_us_ = 0;
    if (is_closing) {
        try {
            t.connection().container().stop();
        } catch (...) {}
    }
}

void QoreAmqpConnection::Handler::on_transport_errorImpl(proton::transport& t) {
    bool is_closing = false;
    {
        std::lock_guard<std::mutex> lock(conn_.wq_mutex_);
        conn_.work_queue_ = nullptr;
        conn_.conn_wq_ = nullptr;
        conn_.transport_live_ = false;
        conn_.connected_ = false;
        is_closing = conn_.closing_.load();
    }
    conn_.connected_since_epoch_us_ = 0;
    if (is_closing) {
        try {
            t.connection().close();
        } catch (...) {}
        try {
            t.connection().container().stop();
        } catch (...) {}
        return;
    }

    conn_.run_transport_error_ = true;
    std::string err_name = t.error().name();
    std::string err = t.error().what();

    // SASL authentication failure or terminal AMQP errors stop immediately without trying other
    // addresses or looping reconnects (avoids locking out accounts on credential failure)
    enum proton::sasl::outcome sasl_out = proton::sasl::NONE;
    try {
        sasl_out = t.sasl().outcome();
    } catch (...) {}
    if (sasl_out == proton::sasl::AUTH || sasl_out == proton::sasl::PERM
            || err_name == "amqp:unauthorized-access" || err_name == "amqp:not-allowed") {
        conn_.run_terminal_error_ = true;
    }

    // Avoid duplicating the error already emitted by on_connection_errorImpl() for the same close
    bool duplicate_conn_err = conn_.run_connection_error_
        && (err.empty() || err == conn_.last_transport_error_);
    if (!duplicate_conn_err) {
        conn_.last_transport_error_ = err;
        if (!conn_.suppress_transport_error_event_) {
            conn_.pushEvent("amqp-error", err);
        }
    }

    // Wake waiting receivers, senders, link-attach, and transaction callers immediately before
    // any reconnect backoff sleep or hostname lookup
    {
        std::lock_guard<std::mutex> lock(conn_.recv_mutex_);
        conn_.recv_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.send_mutex_);
        conn_.send_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.attach_mutex_);
        conn_.attach_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(conn_.txn_mutex_);
        conn_.txn_cv_.broadcast();
    }

    if (!conn_.suppress_connect_error_ || conn_.run_terminal_error_) {
        std::lock_guard<std::mutex> lock(conn_.connect_mutex_);
        if (conn_.connect_error_.empty()) {
            conn_.connect_error_ = err;
        }
        conn_.connect_cv_.broadcast();
    }
}

void QoreAmqpConnection::Handler::on_errorImpl(const proton::error_condition& ec) {
    std::string err = ec.what();
    conn_.connected_ = false;
    ++conn_.errors_;

    {
        std::lock_guard<std::mutex> lock(conn_.connect_mutex_);
        if (conn_.connect_error_.empty()) {
            conn_.connect_error_ = err;
        }
        conn_.connect_cv_.broadcast();
    }
}

void QoreAmqpConnection::handlerFailed(const char* handler, const char* what) noexcept {
    try {
        std::string err = std::string(what) + " (in " + handler + ")";
        connected_ = false;
        ++errors_;
        pushEvent("amqp-error", err);
        {
            std::lock_guard<std::mutex> lock(connect_mutex_);
            if (connect_error_.empty()) {
                connect_error_ = what;
            }
            connect_cv_.broadcast();
        }
        {
            std::lock_guard<std::mutex> lock(recv_mutex_);
            recv_cv_.broadcast();
        }
        {
            std::lock_guard<std::mutex> lock(send_mutex_);
            send_cv_.broadcast();
        }
    } catch (...) {
        // nothing more can be recorded: the connecting thread still ends its wait at its timeout
    }
}

// --- QoreAmqpConnection implementation ---

QoreAmqpConnection::QoreAmqpConnection(const QoreHashNode* options, ExceptionSink* xsink)
    : handler_(*this) {
    // Extract URL (required)
    QoreValue v = options->getKeyValue("url");
    if (v.isNullOrNothing()) {
        xsink->raiseException("AMQP-CONNECTION-ERROR", "missing required 'url' option");
        return;
    }
    if (v.getType() != NT_STRING) {
        xsink->raiseException("AMQP-CONNECTION-ERROR", "'url' option must be a string");
        return;
    }
    QoreStringValueHelper url_str(v);
    if (url_str->empty()) {
        xsink->raiseException("AMQP-CONNECTION-ERROR", "empty 'url' option");
        return;
    }
    std::string raw_url(url_str->c_str(), url_str->size());

    // Parse and validate the URL once; the checked host/port and canonical connect_url
    // both come from parsed_url_ so Proton never parses raw URL text differently
    std::string parse_err;
    if (!QoreAmqpHelper::parseUrlStrict(raw_url, parsed_url_, parse_err)) {
        xsink->raiseException("AMQP-CONNECTION-ERROR", "%s", parse_err.c_str());
        return;
    }

    // Extract optional connection parameters
    v = options->getKeyValue("heartbeat");
    if (!v.isNullOrNothing()) {
        heartbeat_ = static_cast<int>(v.getAsBigInt());
    }

    v = options->getKeyValue("idle_timeout");
    if (!v.isNullOrNothing()) {
        idle_timeout_ = static_cast<int>(v.getAsBigInt());
    }

    v = options->getKeyValue("max_frame_size");
    if (!v.isNullOrNothing()) {
        int64 mfs = v.getAsBigInt();
        if (mfs < 0) {
            xsink->raiseException("AMQP-CONNECTION-ERROR",
                "max_frame_size must not be negative; got " QLLD, mfs);
            return;
        }
        max_frame_size_ = static_cast<int>(mfs);
    }

    v = options->getKeyValue("max_message_size");
    if (!v.isNullOrNothing()) {
        int64 mms = v.getAsBigInt();
        if (mms < 0) {
            xsink->raiseException("AMQP-CONNECTION-ERROR",
                "max_message_size must not be negative; got " QLLD, mms);
            return;
        }
        max_message_size_ = mms;
    }

    v = options->getKeyValue("container_id");
    if (!v.isNullOrNothing()) {
        if (v.getType() == NT_STRING) {
            QoreStringValueHelper s(v);
            container_id_.assign(s->c_str(), s->size());
        }
    }
    // Generate one stable container ID for the lifetime of this connection object so every
    // reconnect preserves the same AMQP container identity for durable subscriptions
    if (container_id_.empty()) {
        container_id_ = proton::uuid::random().str();
    }

    v = options->getKeyValue("virtual_host");
    if (!v.isNullOrNothing()) {
        if (v.getType() == NT_STRING) {
            QoreStringValueHelper s(v);
            virtual_host_.assign(s->c_str(), s->size());
        }
    }

    v = options->getKeyValue("reconnect");
    if (!v.isNullOrNothing()) {
        reconnect_ = v.getAsBool();
    }

    v = options->getKeyValue("max_reconnect_attempts");
    if (!v.isNullOrNothing()) {
        max_reconnect_attempts_ = static_cast<int>(v.getAsBigInt());
    }

    v = options->getKeyValue("reconnect_delay_ms");
    if (!v.isNullOrNothing()) {
        reconnect_delay_ms_ = static_cast<int>(v.getAsBigInt());
    }

    // Extract SSL options
    v = options->getKeyValue("ssl");
    if (!v.isNullOrNothing()) {
        const QoreHashNode* ssl = v.get<const QoreHashNode>();
        if (ssl) {
            // the certificate and key files are the creating code's input, which the connection thread reads later:
            // refused here, before anything is read or connected to, if that code is restricted from the file system
            // (issue #10); any value that is set is checked, also an empty string.  The creating code is judged, so
            // a connection that the host created keeps the host's files when it is lent to restricted code.
            for (const char* key : {"ca_cert", "client_cert", "client_key"}) {
                if (ssl->getKeyValue(key).getType() == NT_STRING && qore_caller_restricts_domain(QDOM_FILESYSTEM)) {
                    xsink->raiseException("PERMISSION-DENIED", "the 'ssl.%s' option cannot be used: the calling code "
                        "is restricted from the FILESYSTEM functional domain", key);
                    return;
                }
            }
            QoreValue sv = ssl->getKeyValue("ca_cert");
            if (!sv.isNullOrNothing()) {
                if (sv.getType() == NT_STRING) {
                    QoreStringValueHelper s(sv);
                    ssl_ca_cert_.assign(s->c_str(), s->size());
                }
            }
            sv = ssl->getKeyValue("client_cert");
            if (!sv.isNullOrNothing()) {
                if (sv.getType() == NT_STRING) {
                    QoreStringValueHelper s(sv);
                    ssl_client_cert_.assign(s->c_str(), s->size());
                }
            }
            sv = ssl->getKeyValue("client_key");
            if (!sv.isNullOrNothing()) {
                if (sv.getType() == NT_STRING) {
                    QoreStringValueHelper s(sv);
                    ssl_client_key_.assign(s->c_str(), s->size());
                }
            }
            sv = ssl->getKeyValue("verify");
            if (!sv.isNullOrNothing()) {
                ssl_verify_ = sv.getAsBool();
            }
        }
    }

    {
        QoreSandboxManagerHelper smh(QoreSandboxManagerHelper::Policy);
        sandboxed_ = (bool)smh;
    }

    // Extract SASL options
    v = options->getKeyValue("sasl");
    if (!v.isNullOrNothing()) {
        const QoreHashNode* sasl = v.get<const QoreHashNode>();
        if (sasl) {
            QoreValue sv = sasl->getKeyValue("mechanism");
            if (!sv.isNullOrNothing()) {
                if (sv.getType() == NT_STRING) {
                    QoreStringValueHelper s(sv);
                    sasl_mechanism_.assign(s->c_str(), s->size());
                } else if (sandboxed_) {
                    xsink->raiseException("AMQP-OPTION-ERROR",
                        "option 'sasl.mechanism' must be a string for sandboxed code");
                    return;
                }
            }
            if (sandboxed_ && !sasl_mechanism_.empty()) {
                bool has_client_cert = parsed_url_.tls
                    && !ssl_client_cert_.empty() && !ssl_client_key_.empty();
                static const char* const allowed_mechs[] = {
                    "ANONYMOUS", "PLAIN", "SCRAM-SHA-1", "SCRAM-SHA-256", "SCRAM-SHA-512",
                    "CRAM-MD5", "DIGEST-MD5", "XOAUTH2", "OAUTHBEARER",
                };
                std::istringstream iss(sasl_mechanism_);
                std::string tok;
                while (iss >> tok) {
                    bool ok = false;
                    if (!strcasecmp(tok.c_str(), "EXTERNAL")) {
                        ok = has_client_cert;
                    } else {
                        for (const char* a : allowed_mechs) {
                            if (!strcasecmp(tok.c_str(), a)) {
                                ok = true;
                                break;
                            }
                        }
                    }
                    if (!ok) {
                        xsink->raiseException("AMQP-OPTION-ERROR",
                            "option 'sasl.mechanism' value '%s' is not allowed for sandboxed code", tok.c_str());
                        return;
                    }
                }
            }
            sv = sasl->getKeyValue("username");
            if (!sv.isNullOrNothing()) {
                if (sv.getType() == NT_STRING) {
                    QoreStringValueHelper s(sv);
                    sasl_username_.assign(s->c_str(), s->size());
                }
            }
            sv = sasl->getKeyValue("password");
            if (!sv.isNullOrNothing()) {
                if (sv.getType() == NT_STRING) {
                    QoreStringValueHelper s(sv);
                    sasl_password_.assign(s->c_str(), s->size());
                }
            }
        }
    }

    // Credentials extracted from the URL during parseUrlStrict() are passed to
    // Proton via connection_options::user()/password() unless explicit SASL options
    // above override them.
}

QoreAmqpConnection::~QoreAmqpConnection() {
    std::unique_lock<std::mutex> lk(lifecycle_mutex_);
    assert(event_thread_id_ == std::thread::id() || event_thread_id_ != std::this_thread::get_id());
    stopAndJoinLocked(lk, /*graceful_close=*/true, nullptr);
    releaseConnectSandbox(nullptr);
}

void QoreAmqpConnection::releaseConnectSandbox(ExceptionSink* xsink) {
    if (connect_sandbox_) {
        if (xsink) {
            connect_sandbox_->deref(xsink);
        } else {
            ExceptionSink local_xsink;
            connect_sandbox_->deref(&local_xsink);
        }
        connect_sandbox_ = nullptr;
    }
    initial_connect_urls_.clear();
}

void QoreAmqpConnection::wakeAllWaiters(const char* connect_err) {
    {
        std::lock_guard<std::mutex> lock(connect_mutex_);
        if (connect_err && connect_error_.empty()) {
            connect_error_ = connect_err;
        }
        connect_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(recv_mutex_);
        recv_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(send_mutex_);
        send_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(attach_mutex_);
        attach_cv_.broadcast();
    }
    {
        std::lock_guard<std::mutex> lock(txn_mutex_);
        txn_cv_.broadcast();
    }
}

void QoreAmqpConnection::stopAndJoinLocked(std::unique_lock<std::mutex>& lk, bool graceful_close,
        ExceptionSink* xsink) {
    // If called from a callback running on the Proton event loop's own thread,
    // never join container_thread_ or destroy container_ (which is on our call stack).
    // Stop the loop immediately so run() unwinds; a subsequent close(), connect(),
    // or ~QoreAmqpConnection() on another thread joins the thread and resets container_.
    if (event_thread_id_ != std::thread::id() && event_thread_id_ == std::this_thread::get_id()) {
        std::shared_ptr<proton::container> cont;
        {
            std::lock_guard<std::mutex> op_lk(container_op_mutex_);
            cont = container_;
        }
        lk.unlock();

        {
            std::lock_guard<std::mutex> wqlk(wq_mutex_);
            closing_ = true;
            work_queue_ = nullptr;
            conn_wq_ = nullptr;
            transport_live_ = false;
            connected_ = false;
        }
        {
            std::lock_guard<std::mutex> rlk(reconnect_mutex_);
            reconnect_cv_.notify_all();
        }
        wakeAllWaiters("connection closed");
        try {
            if (connection_) {
                connection_.close();
            }
        } catch (...) {}
        if (cont) {
            try {
                cont->stop();
            } catch (...) {}
        }

        lk.lock();
        return;
    }

    // If another thread is already stopping/joining the container, wait until it finishes
    if (stopping_) {
        closing_ = true;
        {
            std::lock_guard<std::mutex> rlk(reconnect_mutex_);
            reconnect_cv_.notify_all();
        }
        if (xsink) {
            waitWithCancel(lk, lifecycle_cv_, [this]() { return !stopping_; },
                -1, "AmqpConnection::close", xsink);
        } else {
            while (stopping_) {
                lifecycle_cv_.wait(lk.mutex()->native_handle());
            }
        }
        return;
    }

    // No container or event thread exists; if connect() is in pre-container setup,
    // keep closing_ set so it aborts before spawning a new loop.
    bool has_container = false;
    {
        std::lock_guard<std::mutex> op_lk(container_op_mutex_);
        has_container = static_cast<bool>(container_);
    }
    if (!container_thread_.joinable() && !has_container) {
        connected_ = false;
        if (connecting_) {
            closing_ = true;
            lk.unlock();
            {
                std::lock_guard<std::mutex> rlk(reconnect_mutex_);
                reconnect_cv_.notify_all();
            }
            wakeAllWaiters("connection closed");
            lk.lock();
        } else {
            closing_ = false;
        }
        return;
    }

    stopping_ = true;
    std::thread th = std::move(container_thread_);
    lk.unlock();

#ifdef DEBUG
    // the event thread must not be held when it has to stop
    debugReleaseEventThread();
#endif

    // Signal shutdown and wake any cancellable reconnect backoff wait immediately
    {
        std::lock_guard<std::mutex> wqlk(wq_mutex_);
        closing_ = true;
    }
    {
        std::lock_guard<std::mutex> rlk(reconnect_mutex_);
        reconnect_cv_.notify_all();
    }

    // Wait until on_container_startImpl() is not mid-connect() before taking a snapshot of
    // container_, so stop() never races concurrently with container::connect().
    std::shared_ptr<proton::container> cont;
    {
        std::unique_lock<std::mutex> op_lk(container_op_mutex_);
        container_op_cv_.wait(op_lk, [this]() {
            return container_start_state_ != ContainerStartState::Starting;
        });
        cont = container_;
    }

    // Decide shutdown strategy atomically under wq_mutex_:
    // 1. Live connected session with graceful_close: queue connection_.close() on the FIFO work_queue_
    //    WITHOUT calling cont->stop(), so pending dispositions (e.g. accept()) and the AMQP close frame
    //    flush cleanly before run() exits. If the transport fails mid-close, on_transport_errorImpl() /
    //    on_transport_closeImpl() sees closing_ == true and stops the container.
    // 2. Non-live (connecting / half-open / non-graceful) while a Proton connection work queue exists:
    //    schedule connection_.close() + cont->stop() on conn_wq_ so stop() runs on the event loop
    //    after on_container_start() finishes.
    // 3. No connection created yet (or transport already gone / work_queue rejected): call cont->stop()
    //    directly; since closing_ is already true, on_container_startImpl() will not call c.connect().
    bool handled_on_event_loop = false;
    {
        std::lock_guard<std::mutex> wqlk(wq_mutex_);
        bool live = transport_live_ && (work_queue_ != nullptr);
        proton::work_queue* live_wq = work_queue_;
        proton::work_queue* start_wq = conn_wq_;
        work_queue_ = nullptr;
        transport_live_ = false;
        connected_ = false;

        if (graceful_close && live && live_wq) {
            try {
                handled_on_event_loop = live_wq->add([this, cont]() {
                    try {
                        if (connection_) {
                            connection_.close();
                        } else if (cont) {
                            cont->stop();
                        }
                    } catch (...) {
                        try {
                            if (cont) {
                                cont->stop();
                            }
                        } catch (...) {}
                    }
                });
            } catch (const std::exception& e) {
                handled_on_event_loop = false;
                if (xsink && !*xsink) {
                    xsink->raiseException("AMQP-CONNECTION-ERROR",
                        "error closing connection: %s", e.what());
                }
            } catch (...) {
                handled_on_event_loop = false;
            }
        }

        if (!handled_on_event_loop && start_wq) {
            try {
                handled_on_event_loop = start_wq->add([this, cont]() {
                    try {
                        if (connection_) {
                            connection_.close();
                        }
                    } catch (...) {}
                    try {
                        if (cont) {
                            cont->stop();
                        }
                    } catch (...) {}
                });
            } catch (...) {
                handled_on_event_loop = false;
            }
        }
    }

    wakeAllWaiters("connection closed");

    if (!handled_on_event_loop && cont) {
        try {
            cont->stop();
        } catch (const std::exception& e) {
            if (xsink && !*xsink) {
                xsink->raiseException("AMQP-CONNECTION-ERROR",
                    "error closing connection: %s", e.what());
            }
        } catch (...) {}
    }

    if (th.joinable()) {
        th.join();
    }

    // The event thread has ended: safe to release Proton objects, sandbox reference, and state
    clearLinks();
    releaseConnectSandbox(xsink);

    {
        std::lock_guard<std::mutex> op_lk(container_op_mutex_);
        container_.reset();
        container_start_state_ = ContainerStartState::NotStarted;
    }

    lk.lock();
    event_thread_id_ = std::thread::id();
    connected_ = false;
    connected_since_epoch_us_ = 0;
    if (!connecting_) {
        closing_ = false;
    }
    stopping_ = false;
    lifecycle_cv_.broadcast();
}

void QoreAmqpConnection::connect(ExceptionSink* xsink) {
    // Check cooperative cancellation before network I/O
    if (qore_check_cancel(xsink, "AmqpConnection::connect")) {
        return;
    }

    {
        std::unique_lock<std::mutex> lk(lifecycle_mutex_);
        if (!waitWithCancel(lk, lifecycle_cv_, [this]() { return !stopping_ && !connecting_; },
                -1, "AmqpConnection::connect", xsink)) {
            return;
        }
        if (connected_.load()) {
            return;
        }
        // Clean up any leftover container/thread from a lost, reconnecting, or closed-on-event-thread connection
        bool has_cont = false;
        {
            std::lock_guard<std::mutex> op_lk(container_op_mutex_);
            has_cont = static_cast<bool>(container_);
        }
        if (container_thread_.joinable() || has_cont) {
            stopAndJoinLocked(lk, /*graceful_close=*/false, nullptr);
        }
        if (qore_check_cancel(xsink, "AmqpConnection::connect")) {
            return;
        }
        connecting_ = true;
        closing_ = false;
    }

    auto clear_connecting = [this, xsink]() {
        releaseConnectSandbox(xsink);
        std::lock_guard<std::mutex> lk(lifecycle_mutex_);
        connecting_ = false;
        closing_ = false;
        lifecycle_cv_.broadcast();
    };

    // Any previous container_thread_ has been joined above; capture the governing sandbox policy
    // and check network security access before starting a new container
    releaseConnectSandbox(xsink);
    QoreSandboxManagerHelper smh(QoreSandboxManagerHelper::Policy);
    if (smh) {
        if (!checkNetworkAccessWithManager(smh.get(), &initial_connect_urls_, xsink)) {
            clear_connecting();
            return;
        }
        connect_sandbox_ = smh.get();
        connect_sandbox_->ref();
    }

    // Check certificate files in the caller's sandbox before the background thread reads them.
    if (parsed_url_.tls) {
        if (ssl_client_cert_.empty() != ssl_client_key_.empty()) {
            clear_connecting();
            xsink->raiseException("AMQP-CONNECTION-ERROR",
                "TLS client_cert and client_key must be supplied together");
            return;
        }
        // the restrictions of the code that created the connection were checked when it gave the files (in the
        // constructor); the file-system policy of a sandbox that governs the code that connects applies here
        if (smh) {
            for (const auto* path : {&ssl_ca_cert_, &ssl_client_cert_, &ssl_client_key_}) {
                if (!path->empty() && !smh->checkFilesystemAccess(path->c_str(), QSEC_READ, xsink)) {
                    clear_connecting();
                    return;
                }
            }
        }
    }

    {
        std::unique_lock<std::mutex> lk(lifecycle_mutex_);
        if (closing_.load()) {
            lk.unlock();
            clear_connecting();
            xsink->raiseException("AMQP-CONNECTION-ERROR", "connection closed while connecting");
            return;
        }

        // Start the Proton event/reconnect driver in a background thread
        {
            std::lock_guard<std::mutex> cl(connect_mutex_);
            connect_error_.clear();
        }
        container_thread_registered_ = false;
        reconnect_denied_ = false;
        disconnected_event_pushed_ = false;
        sandbox_reconnect_idx_ = 0;
        last_transport_error_.clear();

        try {
            container_thread_ = std::thread([this]() {
                // Establish happens-before with event_thread_id_ initialization
                {
                    std::lock_guard<std::mutex> barrier(lifecycle_mutex_);
                }
                QoreForeignThreadHelper qfth;
                container_thread_registered_ = static_cast<bool>(qfth);

                auto run_one_attempt = [this](const std::string& target_url, bool defer_connect_err,
                        bool suppress_err_event = false) {
                    current_connect_url_ = target_url;
                    run_opened_ = false;
                    run_clean_remote_close_ = false;
                    run_connection_error_ = false;
                    run_transport_error_ = false;
                    run_terminal_error_ = false;
                    suppress_connect_error_ = defer_connect_err;
                    suppress_transport_error_event_ = suppress_err_event;
                    disconnected_event_pushed_ = false;

                    std::shared_ptr<proton::container> cur;
                    {
                        std::lock_guard<std::mutex> op_lk(container_op_mutex_);
                        if (closing_.load()) {
                            return;
                        }
                        try {
                            cur = std::make_shared<proton::container>(handler_, container_id_);
                        } catch (const std::exception& e) {
                            std::lock_guard<std::mutex> lock(connect_mutex_);
                            if (connect_error_.empty()) {
                                connect_error_ = std::string("failed to create AMQP container: ") + e.what();
                            }
                            connected_ = false;
                            connect_cv_.broadcast();
                            return;
                        }
                        container_ = cur;
                        container_start_state_ = ContainerStartState::NotStarted;
                    }
                    try {
                        cur->run();
                    } catch (const std::exception& e) {
                        std::lock_guard<std::mutex> lock(connect_mutex_);
                        if (connect_error_.empty()) {
                            connect_error_ = e.what();
                        }
                        connected_ = false;
                        connect_cv_.broadcast();
                    }
                    {
                        std::lock_guard<std::mutex> op_lk(container_op_mutex_);
                        container_.reset();
                        container_start_state_ = ContainerStartState::NotStarted;
                        container_op_cv_.notify_all();
                    }
                };

                auto resolve_sandbox_urls = [this](std::vector<std::string>& out_urls,
                        std::string& out_err) -> bool {
                    if (!container_thread_registered_) {
                        out_err = "NETWORK-ACCESS-DENIED: cannot verify network sandbox policy on reconnect";
                        return false;
                    }
                    ExceptionSink xsink;
                    bool allowed = checkNetworkAccessWithManager(connect_sandbox_, &out_urls, &xsink);
                    if (!allowed || xsink || out_urls.empty()) {
                        if (xsink) {
                            QoreValue err_val = xsink.getExceptionErr();
                            QoreValue desc_val = xsink.getExceptionDesc();
                            QoreStringValueHelper err_s(err_val);
                            QoreStringValueHelper desc_s(desc_val);
                            out_err = std::string(err_s->c_str(), err_s->size()) + ": "
                                + std::string(desc_s->c_str(), desc_s->size());
                            xsink.clear();
                        } else if (out_err.empty()) {
                            out_err = "NETWORK-ACCESS-DENIED: reconnect target denied by network security policy";
                        }
                        return false;
                    }
                    return true;
                };

                // Phase 1: initial connect (with sandbox multi-IP failover when connect_sandbox_ is set)
                if (connect_sandbox_) {
                    if (initial_connect_urls_.empty()) {
                        std::string err = "NETWORK-ACCESS-DENIED: no validated IP address available";
                        pushEvent("amqp-error", err);
                        std::lock_guard<std::mutex> lock(connect_mutex_);
                        if (connect_error_.empty()) {
                            connect_error_ = err;
                        }
                        connect_cv_.broadcast();
                        return;
                    }
                    const size_t n_init = initial_connect_urls_.size();
                    for (size_t i = 0; i < n_init && !closing_.load(); ++i) {
                        std::string attempt_url;
                        if (i == 0) {
                            attempt_url = initial_connect_urls_[0];
                        } else if (reconnect_) {
                            std::vector<std::string> next_urls;
                            std::string deny_err;
                            if (!resolve_sandbox_urls(next_urls, deny_err)) {
                                reconnect_denied_ = true;
                                pushEvent("amqp-error", deny_err);
                                std::lock_guard<std::mutex> lock(connect_mutex_);
                                connect_error_ = deny_err;
                                connect_cv_.broadcast();
                                return;
                            }
                            attempt_url = next_urls[i % next_urls.size()];
                        } else {
                            attempt_url = initial_connect_urls_[i];
                        }
                        bool more_initial = (i + 1 < n_init);
                        // Also defer connect_error_ when n_init == 1 && reconnect_ so a policy check
                        // on the failed initial attempt runs before reporting failure
                        bool defer_err = more_initial || (n_init == 1 && reconnect_);
                        run_one_attempt(attempt_url, defer_err);
                        if (run_opened_ || run_terminal_error_ || closing_.load()) {
                            break;
                        }
                        clearProtonStateForReconnect();
                        if (!more_initial && n_init == 1 && reconnect_) {
                            std::vector<std::string> next_urls;
                            std::string deny_err;
                            if (!resolve_sandbox_urls(next_urls, deny_err)) {
                                reconnect_denied_ = true;
                                pushEvent("amqp-error", deny_err);
                                std::lock_guard<std::mutex> lock(connect_mutex_);
                                connect_error_ = deny_err;
                                connect_cv_.broadcast();
                                return;
                            }
                        }
                    }
                } else {
                    run_one_attempt(parsed_url_.connect_url, /*defer_connect_err=*/false);
                }

                // If initial connect did not succeed, wake connect() waiter and stop
                if (!was_connected_) {
                    std::lock_guard<std::mutex> lock(connect_mutex_);
                    if (!connected_.load() && connect_error_.empty()) {
                        connect_error_ = !last_transport_error_.empty()
                            ? last_transport_error_ : "connection closed";
                    }
                    connect_cv_.broadcast();
                    return;
                }

                // Phase 2: cancellable exponential-backoff reconnect loop (qore#9873)
                int reconnect_attempts = 0;
                const int base_delay_ms = reconnect_delay_ms_ > 0 ? reconnect_delay_ms_ : 1000;
                int current_delay_ms = base_delay_ms;
                const int max_delay_ms = std::max(base_delay_ms, 60000);

                while (!closing_.load() && reconnect_ && was_connected_) {
                    // Stop on clean remote close, terminal AMQP errors (e.g. amqp:not-allowed),
                    // or SASL authentication failures
                    if (run_clean_remote_close_ || run_terminal_error_) {
                        break;
                    }

                    if (run_opened_) {
                        reconnect_attempts = 0;
                        current_delay_ms = base_delay_ms;
                        sandbox_reconnect_idx_ = 0;
                    }

                    if (max_reconnect_attempts_ > 0 && reconnect_attempts >= max_reconnect_attempts_) {
                        break;
                    }

                    // Checks the live sandbox policy; false: refused, automatic reconnection stops
                    std::vector<std::string> next_urls;
                    auto check_policy = [this, &resolve_sandbox_urls, &next_urls]() -> bool {
                        next_urls.clear();
                        std::string deny_err;
                        if (resolve_sandbox_urls(next_urls, deny_err)) {
                            return true;
                        }
                        reconnect_denied_ = true;
                        pushEvent("amqp-error", deny_err);
                        std::lock_guard<std::mutex> lock(connect_mutex_);
                        connect_error_ = deny_err;
                        connect_cv_.broadcast();
                        return false;
                    };

                    // a refusal is reported at once and not only after the delay
                    if (connect_sandbox_ && !check_policy()) {
                        break;
                    }

                    // Cancellable backoff sleep: stopAndJoinLocked() wakes reconnect_cv_ immediately
                    if (current_delay_ms > 0) {
                        std::unique_lock<std::mutex> rlk(reconnect_mutex_);
                        reconnect_cv_.wait_for(rlk, std::chrono::milliseconds(current_delay_ms), [this]() {
                            return closing_.load();
                        });
                    }
                    if (closing_.load()) {
                        break;
                    }

                    // the policy and the addresses can have changed during the delay: this answer is the one used
                    std::string target_url = parsed_url_.connect_url;
                    if (connect_sandbox_) {
                        if (!check_policy()) {
                            break;
                        }
                        target_url = next_urls[sandbox_reconnect_idx_++ % next_urls.size()];
                    }

                    clearProtonStateForReconnect();
                    ++reconnect_attempts;
                    bool is_final_attempt = (max_reconnect_attempts_ > 0
                        && reconnect_attempts >= max_reconnect_attempts_);
                    run_one_attempt(target_url, /*defer_connect_err=*/false,
                        /*suppress_err_event=*/is_final_attempt);

                    if (!run_opened_ && !closing_.load() && !run_terminal_error_ && !run_clean_remote_close_) {
                        if (is_final_attempt) {
                            std::string msg = "Too many reconnect attempts ("
                                + std::to_string(max_reconnect_attempts_) + ")";
                            if (!last_transport_error_.empty()) {
                                msg += ": " + last_transport_error_;
                            }
                            pushEvent("amqp-error", msg);
                            break;
                        }
                        current_delay_ms = std::min(current_delay_ms * 2, max_delay_ms);
                    }
                }

                {
                    std::lock_guard<std::mutex> lock(connect_mutex_);
                    if (!connected_.load() && connect_error_.empty()) {
                        connect_error_ = !last_transport_error_.empty()
                            ? last_transport_error_ : "connection closed";
                    }
                    connect_cv_.broadcast();
                }
            });
        } catch (const std::exception& e) {
            {
                std::lock_guard<std::mutex> op_lk(container_op_mutex_);
                container_.reset();
            }
            lk.unlock();
            clear_connecting();
            xsink->raiseException("AMQP-CONNECTION-ERROR",
                "failed to start AMQP event thread: %s", e.what());
            return;
        }
        event_thread_id_ = container_thread_.get_id();
    }

    // Wait for connection with cooperative cancellation (30s timeout)
    std::unique_lock<std::mutex> lock(connect_mutex_);
    bool completed = waitWithCancel(lock, connect_cv_, [this]() {
        return connected_.load() || !connect_error_.empty() || closing_.load();
    }, 30000, "AmqpConnection::connect", xsink);

    bool was_closing = closing_.load();
    std::string err = connect_error_;
    bool is_conn = connected_.load();
    lock.unlock();

    if (*xsink || !completed || was_closing || !err.empty() || !is_conn) {
        if (!*xsink) {
            if (was_closing) {
                xsink->raiseException("AMQP-CONNECTION-ERROR", "connection closed while connecting");
            } else if (!completed) {
                xsink->raiseException("AMQP-CONNECTION-ERROR", "connection timed out after 30 seconds");
            } else if (!err.empty()) {
                xsink->raiseException("AMQP-CONNECTION-ERROR", "failed to connect: %s", err.c_str());
            } else {
                xsink->raiseException("AMQP-CONNECTION-ERROR", "failed to connect");
            }
        }
        std::unique_lock<std::mutex> lk(lifecycle_mutex_);
        stopAndJoinLocked(lk, /*graceful_close=*/false, nullptr);
        connecting_ = false;
        closing_ = false;
        lifecycle_cv_.broadcast();
        return;
    }

    {
        std::lock_guard<std::mutex> lk(lifecycle_mutex_);
        connecting_ = false;
        lifecycle_cv_.broadcast();
    }
}

void QoreAmqpConnection::close(ExceptionSink* xsink) {
    std::unique_lock<std::mutex> lk(lifecycle_mutex_);
    stopAndJoinLocked(lk, /*graceful_close=*/true, xsink);
}

void QoreAmqpConnection::clearProtonStateForReconnect() {
    senders_.clear();
    receivers_.clear();
    pending_deliveries_.clear();
    mgmt_sender_ = proton::sender();
    mgmt_receiver_ = proton::receiver();
    mgmt_receiver_name_.clear();
    mgmt_initialized_ = false;
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        sender_names_.clear();
        receiver_names_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(delivery_mutex_);
        pending_tags_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(recv_mutex_);
        // unsettled messages of the lost session cannot be settled any more, and the peer sends them again; the
        // others (settled by the peer or when they arrived) are not sent again and stay
        for (auto& i : received_messages_) {
            std::queue<ReceivedMessage> kept;
            while (!i.second.empty()) {
                if (!i.second.front().unsettled) {
                    kept.push(std::move(i.second.front()));
                }
                i.second.pop();
            }
            i.second.swap(kept);
        }
        mgmt_reply_address_.clear();
        mgmt_pending_.clear();
        mgmt_replies_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(attach_mutex_);
        attached_receivers_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(wq_mutex_);
        work_queue_ = nullptr;
        conn_wq_ = nullptr;
        transport_live_ = false;
    }
    connection_ = proton::connection();
    cached_session_ = nullptr;
    txn_coordinator_link_ = nullptr;
}

void QoreAmqpConnection::clearLinks() {
    senders_.clear();
    receivers_.clear();
    pending_deliveries_.clear();
    mgmt_sender_ = proton::sender();
    mgmt_receiver_ = proton::receiver();
    mgmt_receiver_name_.clear();
    mgmt_initialized_ = false;
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        sender_names_.clear();
        receiver_names_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(delivery_mutex_);
        pending_tags_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(recv_mutex_);
        received_messages_.clear();
        mgmt_reply_address_.clear();
        mgmt_pending_.clear();
        mgmt_replies_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(attach_mutex_);
        attached_receivers_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(wq_mutex_);
        work_queue_ = nullptr;
        conn_wq_ = nullptr;
        transport_live_ = false;
    }
    // the registry is kept: the links are created again when the connection is opened again
    connection_ = proton::connection();
    was_connected_ = false;
    cached_session_ = nullptr;
    txn_coordinator_link_ = nullptr;
}

bool QoreAmqpConnection::isConnected() const {
    return connected_;
}

bool QoreAmqpConnection::checkConnected(ExceptionSink* xsink) const {
    if (!connected_) {
        xsink->raiseException("AMQP-CONNECTION-ERROR", "not connected to AMQP broker");
        return false;
    }
    return true;
}

bool QoreAmqpConnection::checkNetworkAccess(ExceptionSink* xsink) const {
    QoreSandboxManagerHelper smh(QoreSandboxManagerHelper::Policy);
    if (!smh) {
        return true;
    }
    return checkNetworkAccessWithManager(smh.get(), nullptr, xsink);
}

bool QoreAmqpConnection::checkNetworkAccessWithManager(QoreSandboxManager* sm,
        std::vector<std::string>* resolved_urls, ExceptionSink* xsink) const {
    if (!sm) {
        return true;
    }

    const std::string& host = parsed_url_.host;
    int port = parsed_url_.port;

    // Phase 1: preliminary hostname pattern check (pre-DNS)
    const QoreNetworkSecurityManager& net = sm->network();
    if (!net.checkHostname(host.c_str(), port, QSEC_NET_TCP)) {
        xsink->raiseException("NETWORK-ACCESS-DENIED",
            "access to '%s:%d' is denied by network security policy",
            host.c_str(), port);
        return false;
    }

    // Phase 2: resolve DNS and check all resolved IPs against CIDR deny lists
    // This prevents SSRF where a hostname resolves to a private/internal IP
    struct addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;

    std::string port_str = std::to_string(port);
    struct addrinfo* result = nullptr;
    int rc = getaddrinfo(host.c_str(), port_str.c_str(), &hints, &result);
    if (rc != 0) {
        xsink->raiseException("AMQP-CONNECTION-ERROR",
            "failed to resolve hostname '%s': %s", host.c_str(), gai_strerror(rc));
        return false;
    }

    if (resolved_urls) {
        resolved_urls->clear();
    }
    const char* scheme_prefix = parsed_url_.tls ? "amqps://" : "amqp://";

    // Check every resolved address; deny if any fails the security check
    for (struct addrinfo* rp = result; rp != nullptr; rp = rp->ai_next) {
        if (!sm->checkNetworkAccess(host.c_str(), rp->ai_addr, rp->ai_addrlen,
                QSEC_NET_TCP, xsink)) {
            freeaddrinfo(result);
            if (resolved_urls) {
                resolved_urls->clear();
            }
            return false;
        }
        if (resolved_urls && (rp->ai_family == AF_INET || rp->ai_family == AF_INET6)) {
            char hostbuf[NI_MAXHOST];
            if (getnameinfo(rp->ai_addr, rp->ai_addrlen, hostbuf, sizeof(hostbuf),
                    nullptr, 0, NI_NUMERICHOST) == 0 && !std::strchr(hostbuf, '%')) {
                std::string ip_url = scheme_prefix;
                if (rp->ai_family == AF_INET6) {
                    ip_url += '[';
                    ip_url += hostbuf;
                    ip_url += ']';
                } else {
                    ip_url += hostbuf;
                }
                ip_url += ':';
                ip_url += port_str;
                if (std::find(resolved_urls->begin(), resolved_urls->end(), ip_url) == resolved_urls->end()) {
                    resolved_urls->push_back(std::move(ip_url));
                }
            }
        }
    }

    freeaddrinfo(result);

    if (resolved_urls && resolved_urls->empty()) {
        xsink->raiseException("NETWORK-ACCESS-DENIED",
            "no dialable IP address for '%s:%d' after network security check",
            host.c_str(), port);
        return false;
    }

    return true;
}

QoreStringNode* QoreAmqpConnection::createSender(const char* address, const QoreHashNode* opts,
        ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }
    if (qore_check_cancel(xsink, "AmqpConnection::createSender")) {
        return nullptr;
    }

    std::string addr(address);

    // the work does not reference this stack frame: the thread can give up waiting before it runs
    struct CreateSenderState : public WorkState {
        std::string name;
    };
    std::shared_ptr<CreateSenderState> state = std::make_shared<CreateSenderState>();
    if (!runWork(state, [this, addr](CreateSenderState& st) {
        proton::sender_options so;
        proton::target_options to;
        to.address(addr);
        so.target(to);

        proton::sender s = connection_.open_sender(addr, so);
        st.name = s.name();
        senders_[st.name] = s;
        {
            std::lock_guard<std::mutex> lock(links_mutex_);
            sender_names_.insert(st.name);
        }
        // Register for reconnect recovery (preserve exact link name)
        {
            std::lock_guard<std::mutex> lock(registry_mutex_);
            link_registry_.push_back(LinkInfo{st.name, addr, true, false, ""});
        }
        st.release = [this, name = st.name, addr]() {
            closeSenderLink(name, addr);
        };
    }, 30000, "AmqpConnection::createSender", xsink)) {
        if (!*xsink) {
            xsink->raiseException("AMQP-SENDER-ERROR",
                "timed out creating sender for '%s'", address);
        }
        return nullptr;
    }

    if (!state->error.empty()) {
        xsink->raiseException("AMQP-SENDER-ERROR", "failed to create sender for '%s': %s",
            address, state->error.c_str());
        return nullptr;
    }

    return new QoreStringNode(state->name);
}

void QoreAmqpConnection::applyReceiverMaxMessageSize(proton::receiver& r) const {
    if (max_message_size_ > 0) {
        pn_link_t* link = proton_unwrap<pn_link_t>(r);
        if (link) {
            pn_link_set_max_message_size(link, static_cast<uint64_t>(max_message_size_));
        }
    }
}

QoreStringNode* QoreAmqpConnection::createReceiver(const char* address, const QoreHashNode* opts,
        const QoreHashNode* filter, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }
    if (qore_check_cancel(xsink, "AmqpConnection::createReceiver")) {
        return nullptr;
    }

    std::string name = generateLinkName("receiver");
    std::string addr(address);

    // Extract options
    int credit = 0;
    bool auto_accept = false;
    int prefetch = 0;
    bool shared = false;
    bool global = false;
    std::string selector;

    if (opts) {
        QoreValue v = opts->getKeyValue("credit");
        if (!v.isNullOrNothing()) {
            credit = static_cast<int>(v.getAsBigInt());
        }
        v = opts->getKeyValue("auto_accept");
        if (!v.isNullOrNothing()) {
            auto_accept = v.getAsBool();
        }
        v = opts->getKeyValue("prefetch");
        if (!v.isNullOrNothing()) {
            prefetch = static_cast<int>(v.getAsBigInt());
        }
        v = opts->getKeyValue("shared");
        if (!v.isNullOrNothing()) {
            shared = v.getAsBool();
        }
        v = opts->getKeyValue("global");
        if (!v.isNullOrNothing()) {
            global = v.getAsBool();
        }
    }

    if (filter) {
        QoreValue v = filter->getKeyValue("selector");
        if (v.getType() == NT_STRING) {
            QoreStringValueHelper s(v);
            selector.assign(s->c_str(), s->size());
        }
    }

    // the work does not reference this stack frame: the thread can give up waiting before it runs
    struct CreateReceiverState : public WorkState {
        std::string name;
    };
    std::shared_ptr<CreateReceiverState> state = std::make_shared<CreateReceiverState>();
    if (!runWork(state, [this, addr, shared, global, selector, credit, prefetch, auto_accept]
            (CreateReceiverState& st) {
        proton::receiver_options ro;
        proton::source_options so;
        so.address(addr);

        // Apply shared subscription capabilities
        if (shared || global) {
            std::vector<proton::symbol> caps;
            if (shared) {
                caps.push_back(proton::symbol("shared"));
            }
            if (global) {
                caps.push_back(proton::symbol("global"));
            }
            so.capabilities(caps);
        }

        // Apply JMS selector filter if provided
        if (!selector.empty()) {
            proton::source::filter_map fm;
            proton::symbol filter_key("selector");
            // JMS selector filter descriptor: apache.org:selector-filter:string
            proton::value filter_value;
            proton::codec::encoder enc(filter_value);
            // Encode as described type with descriptor 0x0000468C00000004
            enc << proton::codec::start::described()
                << proton::symbol("apache.org:selector-filter:string")
                << selector
                << proton::codec::finish();
            fm.put(filter_key, filter_value);
            so.filters(fm);
        }

        if (credit > 0) {
            ro.credit_window(credit);
        } else if (prefetch > 0) {
            ro.credit_window(prefetch);
        }
        // Default auto_accept to false so manual disposition works;
        // proton defaults to true which prevents accept/reject/release
        ro.auto_accept(auto_accept);

        ro.source(so);

        proton::receiver r = connection_.open_receiver(addr, ro);
        applyReceiverMaxMessageSize(r);
        st.name = r.name();
        receivers_[st.name] = r;
        {
            std::lock_guard<std::mutex> lock(links_mutex_);
            receiver_names_.insert(st.name);
        }
        // Register for reconnect recovery (preserve exact link name and receiver options)
        {
            std::lock_guard<std::mutex> lock(registry_mutex_);
            link_registry_.push_back(LinkInfo{st.name, addr, false, false, "",
                shared, global, selector, credit > 0 ? credit : prefetch, auto_accept});
        }
        st.release = [this, name = st.name, addr]() {
            closeReceiverLink(name, addr, false);
        };
    }, 30000, "AmqpConnection::createReceiver", xsink)) {
        if (!*xsink) {
            xsink->raiseException("AMQP-RECEIVER-ERROR",
                "timed out creating receiver for '%s'", address);
        }
        return nullptr;
    }

    if (!state->error.empty()) {
        xsink->raiseException("AMQP-RECEIVER-ERROR", "failed to create receiver for '%s': %s",
            address, state->error.c_str());
        return nullptr;
    }
    name = state->name;

    // Wait for the broker to confirm the link attach.  open_receiver() above
    // only schedules the ATTACH frame; with MULTICAST routing (Artemis
    // default) the broker creates the subscription queue on attach, so a
    // sender on another connection that publishes before this point will
    // have its message dropped.
    bool attached = false;
    {
        std::unique_lock<std::mutex> lock(attach_mutex_);
        if (!waitWithCancel(lock, attach_cv_,
                [&]() { return attached_receivers_.count(name) > 0 || !connected_.load() || closing_.load(); },
                30000, "AmqpConnection::createReceiver", xsink)) {
            lock.unlock();
            // the receiver is not returned, so it is closed
            scheduleRelease(state);
            if (!*xsink) {
                xsink->raiseException("AMQP-RECEIVER-ERROR",
                    "timed out waiting for broker to attach receiver for '%s'",
                    address);
            }
            return nullptr;
        }
        attached = attached_receivers_.count(name) > 0;
    }
    if (!attached) {
        scheduleRelease(state);
        xsink->raiseException("AMQP-CONNECTION-ERROR",
            "connection closed while waiting for broker to attach receiver for '%s'",
            address);
        return nullptr;
    }

    return new QoreStringNode(name);
}

void QoreAmqpConnection::closeSenderLink(const std::string& name, const std::string& addr) {
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        sender_names_.erase(name);
    }
    auto i = senders_.find(name);
    if (i == senders_.end()) {
        return;
    }
    proton::sender s = i->second;
    senders_.erase(i);
    // the registry entry of this sender: matched by exact link name
    {
        std::lock_guard<std::mutex> lock(registry_mutex_);
        for (auto it = link_registry_.rbegin(); it != link_registry_.rend(); ++it) {
            if (it->is_sender && it->name == name) {
                link_registry_.erase(std::next(it).base());
                break;
            }
        }
    }
    s.close();
}

void QoreAmqpConnection::closeReceiverLink(const std::string& name, const std::string& addr, bool durable) {
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        receiver_names_.erase(name);
    }
    {
        std::lock_guard<std::mutex> lock(recv_mutex_);
        received_messages_.erase(name);
    }
    {
        std::lock_guard<std::mutex> lock(attach_mutex_);
        attached_receivers_.erase(name);
    }
    auto i = receivers_.find(name);
    if (i == receivers_.end()) {
        return;
    }
    proton::receiver r = i->second;
    receivers_.erase(i);
    // the registry entry of this receiver: matched by exact link name
    {
        std::lock_guard<std::mutex> lock(registry_mutex_);
        for (auto it = link_registry_.rbegin(); it != link_registry_.rend(); ++it) {
            if (!it->is_sender && it->is_durable == durable
                    && (it->name == name || (durable && it->subscription_name == name))) {
                link_registry_.erase(std::next(it).base());
                break;
            }
        }
    }
    // a durable subscription is kept, as with closeDurableReceiver()
    r.close();
}

void QoreAmqpConnection::closeSender(const char* sender_name, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return;
    }

    std::string name(sender_name);
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        if (!sender_names_.erase(name)) {
            xsink->raiseException("AMQP-SENDER-ERROR", "sender '%s' not found", sender_name);
            return;
        }
    }

    // the sender is closed on the event thread
    scheduleWork([this, name]() {
        closeSenderLink(name, std::string());
    }, xsink);
}

void QoreAmqpConnection::closeReceiver(const char* receiver_name, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return;
    }

    std::string name(receiver_name);
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        if (!receiver_names_.erase(name)) {
            xsink->raiseException("AMQP-RECEIVER-ERROR", "receiver '%s' not found", receiver_name);
            return;
        }
    }

    // Clean up any pending messages for this receiver
    {
        std::lock_guard<std::mutex> lock(recv_mutex_);
        received_messages_.erase(name);
    }
    {
        std::lock_guard<std::mutex> lock(attach_mutex_);
        attached_receivers_.erase(name);
    }

    // the receiver is closed on the event thread
    scheduleWork([this, name]() {
        closeReceiverLink(name, std::string(), false);
    }, xsink);
}

QoreHashNode* QoreAmqpConnection::send(const char* sender_name, const QoreAmqpMessage& msg,
        const QoreHashNode* opts, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }
    if (qore_check_cancel(xsink, "AmqpConnection::send")) {
        return nullptr;
    }

    // the sender itself is used on the event thread only
    std::string sender_key(sender_name);
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        if (!sender_names_.count(sender_key)) {
            xsink->raiseException("AMQP-SEND-ERROR", "sender '%s' not found", sender_name);
            return nullptr;
        }
    }

    // Prepare the proton message
    proton::message pmsg;
    try {
        pmsg = msg.getProtonMessage();
    } catch (const std::exception& e) {
        xsink->raiseException("AMQP-SEND-ERROR",
            "failed to prepare message: %s", e.what());
        return nullptr;
    }

    // Apply send options
    if (opts) {
        QoreValue v = opts->getKeyValue("ttl");
        if (!v.isNullOrNothing()) {
            pmsg.ttl(proton::duration(static_cast<int64_t>(v.getAsBigInt())));
        }
        v = opts->getKeyValue("priority");
        if (!v.isNullOrNothing()) {
            pmsg.priority(static_cast<uint8_t>(v.getAsBigInt()));
        }
        v = opts->getKeyValue("durable");
        if (!v.isNullOrNothing()) {
            pmsg.durable(v.getAsBool());
        }
        v = opts->getKeyValue("first_acquirer");
        if (!v.isNullOrNothing()) {
            pmsg.first_acquirer(v.getAsBool());
        }
        v = opts->getKeyValue("delivery_count");
        if (!v.isNullOrNothing()) {
            pmsg.delivery_count(static_cast<uint32_t>(v.getAsBigInt()));
        }
    }

    // Send via work queue and wait for broker confirmation
    // Capture transaction state for the lambda
    bool is_transacted = txn_active_.load();
    proton::binary send_txn_id;
    if (is_transacted) {
        std::lock_guard<std::mutex> lock(txn_mutex_);
        send_txn_id = txn_id_;
    }

    // the work does not reference this stack frame: the thread can give up waiting before it runs
    struct SendState : public WorkState {
        std::string sender_name;
        proton::message msg;
        std::string tag_key;
    };
    std::shared_ptr<SendState> state = std::make_shared<SendState>();
    state->sender_name = sender_key;
    state->msg = std::move(pmsg);
    if (!runWork(state, [this, is_transacted, send_txn_id](SendState& st) {
        auto sit = senders_.find(st.sender_name);
        if (sit == senders_.end()) {
            st.error = "sender '" + st.sender_name + "' not found";
            return;
        }
        // Use Proton C API for full control over the delivery — this enables
        // setting TransactionalState on the TRANSFER frame for transacted sends
        pn_link_t* c_link = proton_unwrap<pn_link_t>(sit->second);
        pn_message_t* c_msg = proton_unwrap<pn_message_t>(st.msg);

        // Generate a unique delivery tag
        static std::atomic<int> send_tag_counter{0};
        std::string dtag = "s-" + std::to_string(++send_tag_counter);

        // Create delivery with explicit tag
        pn_delivery_t* dlv = pn_delivery(c_link,
            pn_dtag(dtag.c_str(), dtag.size()));

        // If transacted, set TransactionalState on the delivery BEFORE
        // sending. The Proton transport includes delivery->local state in
        // the TRANSFER frame when it's set before the link bytes are sent.
        if (is_transacted && !send_txn_id.empty()) {
            pn_delivery_update(dlv, 0x34);  // TransactionalState descriptor
            pn_data_t* disp_data = pn_disposition_data(
                pn_delivery_local(dlv));
            pn_data_clear(disp_data);
            // TransactionalState fields: list(binary txn-id, *outcome)
            pn_data_put_list(disp_data);
            pn_data_enter(disp_data);
            pn_data_put_binary(disp_data, pn_bytes(send_txn_id.size(),
                reinterpret_cast<const char*>(send_txn_id.data())));
            pn_data_exit(disp_data);
        }

        // Encode message to buffer (using dynamic allocation variant)
        pn_rwbytes_t buf = {0, nullptr};
        ssize_t rc = pn_message_encode2(c_msg, &buf);
        if (rc < 0) {
            free(buf.start);
            st.error = "failed to encode message: " +
                std::string(pn_error_text(pn_message_error(c_msg)));
        } else {
            // Send encoded bytes on the link (uses the current delivery)
            pn_link_send(c_link, buf.start, rc);
            pn_link_advance(c_link);
            free(buf.start);

            // Extract delivery tag for confirmation tracking
            pn_delivery_tag_t ptag = pn_delivery_tag(dlv);
            proton::binary tag(ptag.start, ptag.start + ptag.size);
            std::ostringstream oss;
            for (uint8_t b : tag) {
                oss << std::hex << std::setfill('0') << std::setw(2)
                    << static_cast<int>(b);
            }
            st.tag_key = oss.str();
            {
                std::lock_guard<std::mutex> lock(send_mutex_);
                send_results_[st.tag_key] = SendResult{false, false, "", tag};
            }
            bytes_sent_ += rc;
            st.release = [this, tag_key = st.tag_key]() {
                std::lock_guard<std::mutex> lock(send_mutex_);
                send_results_.erase(tag_key);
            };
        }
    }, 30000, "AmqpConnection::send", xsink)) {
        if (!*xsink) {
            xsink->raiseException("AMQP-SEND-ERROR", "timed out sending message");
        }
        return nullptr;
    }

    if (!state->error.empty()) {
        xsink->raiseException("AMQP-SEND-ERROR", "failed to send message: %s", state->error.c_str());
        return nullptr;
    }
    std::string tag_key = state->tag_key;

    // For transacted sends, the broker confirms deliveries only at discharge
    // (commit/rollback), not individually. Skip the confirmation wait.
    bool accepted = false;
    std::string tracker_error;
    proton::binary delivery_tag;

    if (is_transacted) {
        // Transacted: assume accepted — actual outcome comes at commit/rollback
        accepted = true;
        std::lock_guard<std::mutex> lock(send_mutex_);
        auto it = send_results_.find(tag_key);
        if (it != send_results_.end()) {
            delivery_tag = it->second.tag;
            send_results_.erase(it);
        }
    } else {
        // Non-transacted: wait for broker confirmation
        std::unique_lock<std::mutex> lock(send_mutex_);
        bool confirmed = waitWithCancel(lock, send_cv_, [&, this]() {
            auto it = send_results_.find(tag_key);
            if (it != send_results_.end() && it->second.done) {
                accepted = it->second.accepted;
                tracker_error = it->second.error;
                delivery_tag = it->second.tag;
                return true;
            }
            return !connected_.load();
        }, 30000, "AmqpConnection::send", xsink);

        send_results_.erase(tag_key);

        if (*xsink) {
            return nullptr;
        }

        if (!confirmed && connected_) {
            accepted = true;
        }
    }

    if (!is_transacted && !connected_ && !accepted) {
        xsink->raiseException("AMQP-SEND-ERROR", "connection lost while waiting for send confirmation");
        return nullptr;
    }

    if (!tracker_error.empty()) {
        xsink->raiseException("AMQP-SEND-ERROR", "broker error: %s", tracker_error.c_str());
        return nullptr;
    }

    // Build delivery info response
    ReferenceHolder<QoreHashNode> info(new QoreHashNode(hashdeclAmqpDeliveryInfo, xsink), xsink);
    BinaryNode* tag_node = new BinaryNode;
    if (!delivery_tag.empty()) {
        tag_node->append(delivery_tag.data(), delivery_tag.size());
    }
    info->setKeyValue("tag", tag_node, xsink);
    info->setKeyValue("settled", accepted, xsink);
    info->setKeyValue("state", new QoreStringNode(accepted ? "accepted" : "rejected"), xsink);
    return info.release();
}

QoreListNode* QoreAmqpConnection::sendBatch(const char* sender_name,
        const QoreListNode* msgs, const QoreHashNode* opts, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }
    if (qore_check_cancel(xsink, "AmqpConnection::sendBatch")) {
        return nullptr;
    }
    if (!msgs || !msgs->size()) {
        return new QoreListNode(hashdeclAmqpDeliveryInfo->getTypeInfo());
    }

    // the sender itself is used on the event thread only
    std::string sender_key(sender_name);
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        if (!sender_names_.count(sender_key)) {
            xsink->raiseException("AMQP-SEND-ERROR", "sender '%s' not found", sender_name);
            return nullptr;
        }
    }

    // Capture transaction state
    bool is_transacted = txn_active_.load();
    proton::binary send_txn_id;
    if (is_transacted) {
        std::lock_guard<std::mutex> lock(txn_mutex_);
        send_txn_id = txn_id_;
    }

    // Prepare all messages
    size_t count = msgs->size();
    std::vector<proton::message> pmsgs(count);
    for (size_t i = 0; i < count; ++i) {
        QoreValue v = msgs->retrieveEntry(i);
        if (v.getType() != NT_OBJECT) {
            xsink->raiseException("AMQP-SEND-ERROR",
                "batch element %zu is not an AmqpMessage", i);
            return nullptr;
        }
        QoreObject* obj = v.get<QoreObject>();
        QoreAmqpMessage* qmsg = static_cast<QoreAmqpMessage*>(
            obj->getReferencedPrivateData(CID_AMQPMESSAGE, xsink));
        if (!qmsg) {
            if (!*xsink) {
                xsink->raiseException("AMQP-SEND-ERROR",
                    "batch element %zu is not an AmqpMessage", i);
            }
            return nullptr;
        }
        try {
            pmsgs[i] = qmsg->getProtonMessage();
        } catch (const std::exception& e) {
            qmsg->deref(xsink);
            xsink->raiseException("AMQP-SEND-ERROR",
                "failed to prepare batch message %zu: %s", i, e.what());
            return nullptr;
        }
        qmsg->deref(xsink);

        // Apply send options
        if (opts) {
            QoreValue ov = opts->getKeyValue("durable");
            if (!ov.isNullOrNothing()) {
                pmsgs[i].durable(ov.getAsBool());
            }
            ov = opts->getKeyValue("ttl");
            if (!ov.isNullOrNothing()) {
                pmsgs[i].ttl(proton::duration(static_cast<int64_t>(ov.getAsBigInt())));
            }
            ov = opts->getKeyValue("priority");
            if (!ov.isNullOrNothing()) {
                pmsgs[i].priority(static_cast<uint8_t>(ov.getAsBigInt()));
            }
        }
    }

    // Send all in a single work queue lambda; the work does not reference this stack frame: the thread can give up
    // waiting before it runs
    struct SendBatchState : public WorkState {
        std::string sender_name;
        std::vector<proton::message> msgs;
        std::vector<std::string> tag_keys;
    };
    std::shared_ptr<SendBatchState> state = std::make_shared<SendBatchState>();
    state->sender_name = sender_key;
    state->msgs = std::move(pmsgs);
    state->tag_keys.resize(count);
    if (!runWork(state, [this, is_transacted, send_txn_id](SendBatchState& st) {
        auto sit = senders_.find(st.sender_name);
        if (sit == senders_.end()) {
            st.error = "sender '" + st.sender_name + "' not found";
            return;
        }
        pn_link_t* c_link = proton_unwrap<pn_link_t>(sit->second);
        static std::atomic<int> batch_tag_counter{0};

        for (size_t i = 0; i < st.msgs.size(); ++i) {
            int tag_num = ++batch_tag_counter;
            std::string dtag = "b-" + std::to_string(tag_num);

            pn_delivery_t* dlv = pn_delivery(c_link,
                pn_dtag(dtag.c_str(), dtag.size()));

            if (is_transacted && !send_txn_id.empty()) {
                pn_delivery_update(dlv, 0x34);
                pn_data_t* disp_data = pn_disposition_data(
                    pn_delivery_local(dlv));
                pn_data_clear(disp_data);
                pn_data_put_list(disp_data);
                pn_data_enter(disp_data);
                pn_data_put_binary(disp_data, pn_bytes(send_txn_id.size(),
                    reinterpret_cast<const char*>(send_txn_id.data())));
                pn_data_exit(disp_data);
            }

            pn_message_t* c_msg = proton_unwrap<pn_message_t>(st.msgs[i]);
            pn_rwbytes_t buf = {0, nullptr};
            ssize_t rc = pn_message_encode2(c_msg, &buf);
            if (rc < 0) {
                free(buf.start);
                st.error = "failed to encode batch message " +
                    std::to_string(i);
                break;
            }
            pn_link_send(c_link, buf.start, rc);
            pn_link_advance(c_link);
            free(buf.start);

            pn_delivery_tag_t ptag = pn_delivery_tag(dlv);
            proton::binary tag(ptag.start, ptag.start + ptag.size);
            std::ostringstream oss;
            for (uint8_t b : tag) {
                oss << std::hex << std::setfill('0') << std::setw(2)
                    << static_cast<int>(b);
            }
            st.tag_keys[i] = oss.str();
            {
                std::lock_guard<std::mutex> lock(send_mutex_);
                send_results_[st.tag_keys[i]] = SendResult{false, false, "", tag};
            }
            bytes_sent_ += rc;
        }
        st.release = [this, tag_keys = st.tag_keys]() {
            std::lock_guard<std::mutex> lock(send_mutex_);
            for (const std::string& tag_key : tag_keys) {
                send_results_.erase(tag_key);
            }
        };
    }, 30000, "AmqpConnection::sendBatch", xsink)) {
        if (!*xsink) {
            xsink->raiseException("AMQP-SEND-ERROR", "timed out sending the batch");
        }
        return nullptr;
    }

    // the results of the deliveries are removed when this call returns
    std::vector<std::string> tag_keys = state->tag_keys;
    struct SendResultCleanup {
        QoreAmqpConnection& conn;
        const std::vector<std::string>& tag_keys;

        ~SendResultCleanup() {
            std::lock_guard<std::mutex> lock(conn.send_mutex_);
            for (const std::string& tag_key : tag_keys) {
                conn.send_results_.erase(tag_key);
            }
        }
    } send_result_cleanup{*this, tag_keys};

    if (!state->error.empty()) {
        xsink->raiseException("AMQP-SEND-ERROR", "batch send failed: %s", state->error.c_str());
        return nullptr;
    }

    // Wait for confirmations (skip for transacted — broker confirms at discharge)
    bool confirmed = is_transacted;
    if (!is_transacted) {
        std::unique_lock<std::mutex> lock(send_mutex_);
        confirmed = waitWithCancel(lock, send_cv_, [&, this]() {
            for (size_t i = 0; i < count; ++i) {
                auto it = send_results_.find(tag_keys[i]);
                if (it == send_results_.end() || !it->second.done) {
                    return false;
                }
            }
            return true;
        }, 30000, "AmqpConnection::sendBatch", xsink);

        if (*xsink) {
            return nullptr;
        }
    }

    {
        std::lock_guard<std::mutex> lock(send_mutex_);

        // Build result list
        ReferenceHolder<QoreListNode> result(
            new QoreListNode(hashdeclAmqpDeliveryInfo->getTypeInfo()), xsink);
        for (size_t i = 0; i < count; ++i) {
            auto it = send_results_.find(tag_keys[i]);
            bool accepted = is_transacted || (confirmed && it != send_results_.end() && it->second.accepted);
            proton::binary dtag;
            if (it != send_results_.end()) {
                dtag = it->second.tag;
                send_results_.erase(it);
            }

            ReferenceHolder<QoreHashNode> info(
                new QoreHashNode(hashdeclAmqpDeliveryInfo, xsink), xsink);
            BinaryNode* tag_node = new BinaryNode;
            if (!dtag.empty()) {
                tag_node->append(dtag.data(), dtag.size());
            }
            info->setKeyValue("tag", tag_node, xsink);
            info->setKeyValue("settled", accepted, xsink);
            info->setKeyValue("state",
                new QoreStringNode(accepted ? "accepted" : "unknown"), xsink);
            result->push(info.release(), xsink);
            messages_sent_ += accepted ? 1 : 0;
        }
        if (*xsink) {
            return nullptr;
        }
        return result.release();
    }
}

QoreObject* QoreAmqpConnection::receive(QoreObject* self, const char* receiver_name,
        int64 timeout_ms, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }

    // Verify receiver exists
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        if (!receiver_names_.count(receiver_name)) {
            xsink->raiseException("AMQP-RECEIVE-ERROR", "receiver '%s' not found", receiver_name);
            return nullptr;
        }
    }

    // Wait for a message with cooperative cancellation; a negative timeout does not wait, as before
    std::string recv_name(receiver_name);
    ReceivedMessage rm;
    {
        std::unique_lock<std::mutex> lock(recv_mutex_);
        if (!waitWithCancel(lock, recv_cv_, [this, &recv_name]() {
            auto it = received_messages_.find(recv_name);
            return (it != received_messages_.end() && !it->second.empty()) || !connected_;
        }, timeout_ms > 0 ? timeout_ms : 0, "AmqpConnection::receive", xsink)) {
            // cancelled (exception raised) or timed out (return NOTHING)
            return nullptr;
        }
        auto it = received_messages_.find(recv_name);
        if (it == received_messages_.end() || it->second.empty()) {
            xsink->raiseException("AMQP-CONNECTION-ERROR",
                "connection lost while waiting for message");
            return nullptr;
        }
        rm = std::move(it->second.front());
        it->second.pop();
    }

    if (!rm.error_code.empty()) {
        xsink->raiseException(rm.error_code.c_str(), "%s", rm.error_desc.c_str());
        return nullptr;
    }

    // Create QoreAmqpMessage from the proton message with delivery tag
    proton::binary dtag = rm.tag;
    QoreAmqpMessage* qmsg;
    try {
        qmsg = new QoreAmqpMessage(rm.msg, dtag, xsink);
    } catch (const std::exception& e) {
        xsink->raiseException("AMQP-RECEIVE-ERROR",
            "failed to decode received message: %s", e.what());
        return nullptr;
    }
    if (*xsink) {
        delete qmsg;
        return nullptr;
    }

    // Create Qore object wrapping the message
    return new QoreObject(QC_AMQPMESSAGE, getProgram(), qmsg);
}

void QoreAmqpConnection::settle(const BinaryNode* delivery_tag, void (*disposition)(proton::delivery&),
        ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return;
    }

    if (isSettledTag(delivery_tag)) {
        return;
    }

    std::string tag_key = deliveryTagKey(delivery_tag);
    {
        std::lock_guard<std::mutex> lock(delivery_mutex_);
        if (!pending_tags_.erase(tag_key)) {
            xsink->raiseException("AMQP-DELIVERY-ERROR", "delivery tag not found");
            return;
        }
    }

    // the delivery is settled on the event thread
    scheduleWork([this, tag_key, disposition]() {
        auto it = pending_deliveries_.find(tag_key);
        if (it == pending_deliveries_.end()) {
            return;
        }
        proton::delivery delivery = it->second;
        pending_deliveries_.erase(it);
        disposition(delivery);
    }, xsink);
}

void QoreAmqpConnection::accept(const BinaryNode* delivery_tag, ExceptionSink* xsink) {
    settle(delivery_tag, [](proton::delivery& d) { d.accept(); }, xsink);
}

void QoreAmqpConnection::reject(const BinaryNode* delivery_tag, ExceptionSink* xsink) {
    settle(delivery_tag, [](proton::delivery& d) { d.reject(); }, xsink);
}

void QoreAmqpConnection::release(const BinaryNode* delivery_tag, ExceptionSink* xsink) {
    settle(delivery_tag, [](proton::delivery& d) { d.release(); }, xsink);
}

void QoreAmqpConnection::modify(const BinaryNode* delivery_tag, bool failed, bool undeliverable,
        const QoreHashNode* annotations, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return;
    }
    // the annotations are encoded here; the AMQP data object is not shared, so the event thread can copy it into
    // the disposition
    std::shared_ptr<pn_data_t> ann;
    if (annotations && !annotations->empty()) {
        ann.reset(pn_data(0), pn_data_free);
        if (putAnnotations(ann.get(), annotations, xsink)) {
            return;
        }
    }
    if (isSettledTag(delivery_tag)) {
        return;
    }

    std::string tag_key = deliveryTagKey(delivery_tag);
    {
        std::lock_guard<std::mutex> lock(delivery_mutex_);
        if (!pending_tags_.erase(tag_key)) {
            xsink->raiseException("AMQP-DELIVERY-ERROR", "delivery tag not found");
            return;
        }
    }

    // the Proton C++ API settles with the modified outcome without its fields, so the C disposition API is used; on
    // the event thread
    scheduleWork([this, tag_key, failed, undeliverable, ann]() {
        auto it = pending_deliveries_.find(tag_key);
        if (it == pending_deliveries_.end()) {
            return;
        }
        proton::delivery delivery = it->second;
        pending_deliveries_.erase(it);
        pn_delivery_t* dlv = proton_unwrap<pn_delivery_t>(delivery);
        pn_disposition_t* disp = pn_delivery_local(dlv);
        pn_disposition_set_failed(disp, failed);
        pn_disposition_set_undeliverable(disp, undeliverable);
        if (ann) {
            pn_data_copy(pn_disposition_annotations(disp), ann.get());
        }
        pn_delivery_update(dlv, PN_MODIFIED);
        pn_delivery_settle(dlv);
    }, xsink);
}

int QoreAmqpConnection::putAnnotations(pn_data_t* data, const QoreHashNode* annotations, ExceptionSink* xsink) {
    // message annotations are a map with symbol keys
    pn_data_put_map(data);
    pn_data_enter(data);
    ConstHashIterator i(annotations);
    while (i.next()) {
        const char* key = i.getKey();
        pn_data_put_symbol(data, pn_bytes(strlen(key), key));
        if (putData(data, i.get(), xsink)) {
            return -1;
        }
    }
    pn_data_exit(data);
    return 0;
}

int QoreAmqpConnection::putData(pn_data_t* data, const QoreValue& val_arg, ExceptionSink* xsink) {
    // the same conversions as QoreAmqpHelper::qoreToProton()
    const QoreValue val = val_arg.resolveIndirect();
    if (val.isNullOrNothing()) {
        pn_data_put_null(data);
        return 0;
    }
    switch (val.getType()) {
        case NT_BOOLEAN:
            pn_data_put_bool(data, val.getAsBool());
            return 0;
        case NT_INT:
            pn_data_put_long(data, val.getAsBigInt());
            return 0;
        case NT_FLOAT:
        case NT_NUMBER:
            pn_data_put_double(data, val.getAsFloat());
            return 0;
        case NT_STRING: {
            QoreStringValueHelper str(val, QCS_UTF8, xsink);
            if (*xsink) {
                return -1;
            }
            pn_data_put_string(data, pn_bytes(str->size(), str->c_str()));
            return 0;
        }
        case NT_BINARY: {
            const BinaryNode* bin = val.get<const BinaryNode>();
            pn_data_put_binary(data, pn_bytes(bin->size(), static_cast<const char*>(bin->getPtr())));
            return 0;
        }
        case NT_DATE:
            pn_data_put_timestamp(data, QoreAmqpHelper::dateToTimestamp(val.get<const DateTimeNode>()).milliseconds());
            return 0;
        case NT_HASH: {
            pn_data_put_map(data);
            pn_data_enter(data);
            ConstHashIterator i(val.get<const QoreHashNode>());
            while (i.next()) {
                const char* key = i.getKey();
                pn_data_put_string(data, pn_bytes(strlen(key), key));
                if (putData(data, i.get(), xsink)) {
                    return -1;
                }
            }
            pn_data_exit(data);
            return 0;
        }
        case NT_LIST: {
            pn_data_put_list(data);
            pn_data_enter(data);
            ConstListIterator i(val.get<const QoreListNode>());
            while (i.next()) {
                if (putData(data, i.getValue(), xsink)) {
                    return -1;
                }
            }
            pn_data_exit(data);
            return 0;
        }
        default:
            xsink->raiseException("AMQP-TYPE-ERROR", "unsupported Qore type '%s' for AMQP conversion",
                val.getFullTypeName());
            return -1;
    }
}

void QoreAmqpConnection::scheduleCoordinatorGuard() {
#if PN_VERSION_MAJOR > 0 || PN_VERSION_MINOR >= 40
    // Proton C++ >= 0.40.0 added a coordinator rejection in
    // messaging_adapter::on_link_remote_open() (PROTON-2825). When the broker
    // responds to our coordinator ATTACH, the adapter sees PN_COORDINATOR on
    // the remote target and closes the link with "amqp:not-implemented" BEFORE
    // our handler is called.
    //
    // Workaround: schedule a guard work item that is executed by
    // run_all_jobs() before each event dispatch (see
    // proactor_container_impl.cpp:562-567 — run_all_jobs() runs for every
    // event before the messaging_adapter dispatches it). When the guard
    // detects that the broker has set the remote target to PN_COORDINATOR, it
    // changes the type to PN_TARGET so the adapter's check does not match.
    // This is safe because the target type is only meaningful during the ATTACH
    // exchange and does not affect subsequent Declare/Discharge messages.
    //
    // The guard re-schedules itself (via work_queue::add) until it either
    // succeeds or the link is closed/gone. Each re-schedule triggers a
    // pn_connection_wake, so the event loop does not block while waiting.
    std::lock_guard<std::mutex> lock(wq_mutex_);
    if (!work_queue_) {
        return;
    }
    work_queue_->add(proton::make_work([this]() {
        pn_link_t* c_link = txn_coordinator_link_;
        if (!c_link) {
            return;  // coordinator gone — nothing to guard
        }
        int state = pn_link_state(c_link);
        if (state & PN_LOCAL_CLOSED) {
            return;  // already closed (adapter or broker) — stop guarding
        }
        pn_terminus_t* remote_target = pn_link_remote_target(c_link);
        if (pn_terminus_get_type(remote_target) == PN_COORDINATOR) {
            // Broker has responded — neutralize the target type before the
            // messaging_adapter's on_link_remote_open() can reject it.
            pn_terminus_set_type(remote_target, PN_TARGET);
            return;  // done — no need to reschedule
        }
        // Remote target not set yet (broker hasn't responded); reschedule
        // so the guard is present for the next event dispatch cycle.
        {
            std::lock_guard<std::mutex> lk(wq_mutex_);
            if (work_queue_) {
                work_queue_->add(proton::make_work([this]() {
                    // Re-check directly rather than recursing through
                    // scheduleCoordinatorGuard to avoid extra locking overhead.
                    pn_link_t* cl = txn_coordinator_link_;
                    if (!cl || (pn_link_state(cl) & PN_LOCAL_CLOSED)) {
                        return;
                    }
                    pn_terminus_t* rt = pn_link_remote_target(cl);
                    if (pn_terminus_get_type(rt) == PN_COORDINATOR) {
                        pn_terminus_set_type(rt, PN_TARGET);
                        return;
                    }
                    // Still not set — schedule one more round.
                    scheduleCoordinatorGuard();
                }));
            }
        }
    }));
#endif  // PN_VERSION_MAJOR > 0 || PN_VERSION_MINOR >= 40
}

void QoreAmqpConnection::beginTransaction(ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return;
    }
    if (qore_check_cancel(xsink, "AmqpConnection::beginTransaction")) {
        return;
    }

    if (txn_active_) {
        xsink->raiseException("AMQP-TRANSACTION-ERROR", "a transaction is already active");
        return;
    }

    // Reset transaction state
    {
        std::lock_guard<std::mutex> lock(txn_mutex_);
        txn_coordinator_ready_ = false;
        txn_declare_done_ = false;
        txn_discharge_done_ = false;
        txn_error_.clear();
        txn_id_.clear();
    }

    // Step 1: Create coordinator sender link using C API (needed to set PN_COORDINATOR target); the work does not
    // reference this stack frame: the thread can give up waiting before it runs
    std::shared_ptr<WorkState> link_state = std::make_shared<WorkState>();
    if (!runWork(link_state, [this](WorkState& st) {
        // A coordinator link declares any number of transactions: an open coordinator is used again, as a second
        // link with the same name would not get credit
        if (txn_coordinator_link_) {
            pn_state_t state = pn_link_state(txn_coordinator_link_);
            if ((state & PN_LOCAL_ACTIVE) && (state & PN_REMOTE_ACTIVE)) {
                if (pn_link_credit(txn_coordinator_link_) > 0) {
                    // on_sendable() is not called again while the link has credit
                    std::lock_guard<std::mutex> lock(txn_mutex_);
                    txn_coordinator_ready_ = true;
                    txn_cv_.broadcast();
                }
                return;
            }
        }

        // Get the session for coordinator creation.
        // cached_session_ is set from on_sender_open/on_receiver_open which
        // fires when any link opens (before beginTransaction is called).
        // Get session from an existing link, or create a temp one.
        // Use proton_unwrap to get pn_link_t* from proton::sender —
        // layout verified identical on macOS (0.39.0) and Linux CI (0.40.0):
        // sender=24 bytes, polymorphic, pn_link_t* at offset sizeof(void*).
        pn_session_t* c_sess = cached_session_;
        if (!c_sess) {
            std::lock_guard<std::mutex> lk2(links_mutex_);
            if (!senders_.empty()) {
                c_sess = pn_link_session(proton_unwrap<pn_link_t>(senders_.begin()->second));
            } else if (!receivers_.empty()) {
                c_sess = pn_link_session(proton_unwrap<pn_link_t>(receivers_.begin()->second));
            }
        }
        if (!c_sess) {
            proton::sender probe = connection_.open_sender("_txn_probe");
            pn_link_t* probe_link = proton_unwrap<pn_link_t>(probe);
            c_sess = pn_link_session(probe_link);
            cached_session_ = c_sess;
            probe.close();
        }
        if (!c_sess) {
            st.error = "failed to obtain session for transaction coordinator";
            return;
        }
        cached_session_ = c_sess;

        // Create coordinator via C API: pn_sender() + set PN_COORDINATOR
        // BEFORE pn_link_open(). This ensures the ATTACH frame carries the
        // coordinator target type (open_sender() serializes the ATTACH
        // immediately, so modifying the terminus after is too late).
        pn_link_t* c_link = pn_sender(c_sess, TXN_COORDINATOR_NAME);
        pn_terminus_set_type(pn_link_target(c_link), PN_COORDINATOR);
        pn_link_open(c_link);
        txn_coordinator_link_ = c_link;
        st.release = [this, c_link]() {
            if (txn_coordinator_link_ == c_link) {
                txn_coordinator_link_ = nullptr;
            }
            pn_link_close(c_link);
        };

        // Workaround for Proton C++ >= 0.40.0 (PROTON-2825):
        // The C++ messaging_adapter's on_link_remote_open() rejects ANY link
        // whose remote target is PN_COORDINATOR by setting amqp:not-implemented
        // and calling pn_link_close(). This was intended for server-side
        // rejection of incoming coordinator links but also breaks client-side
        // coordinators created via the C API.
        //
        // Fix: schedule a guard work item that runs via run_all_jobs() BEFORE
        // each event dispatch. When the broker's ATTACH response sets the
        // remote target to PN_COORDINATOR, the guard changes it to PN_TARGET
        // before the adapter checks it. This prevents the rejection while
        // preserving correct coordinator behavior (the target type is only
        // checked during ATTACH exchange, not for subsequent messages).
        scheduleCoordinatorGuard();
    }, 30000, "AmqpConnection::beginTransaction", xsink)) {
        if (!*xsink) {
            xsink->raiseException("AMQP-TRANSACTION-ERROR",
                "timed out creating the transaction coordinator");
        }
        return;
    }
    if (!link_state->error.empty()) {
        xsink->raiseException("AMQP-TRANSACTION-ERROR",
            "failed to create transaction coordinator: %s", link_state->error.c_str());
        return;
    }

    // the coordinator is closed unless the transaction is started
    struct CoordinatorGuard {
        QoreAmqpConnection& conn;
        const std::shared_ptr<WorkState>& state;
        bool started;

        ~CoordinatorGuard() {
            if (!started) {
                conn.scheduleRelease(state);
            }
        }
    } coordinator_guard{*this, link_state, false};

    // Step 2: Wait for coordinator to get credit (on_sendable)
    {
        std::unique_lock<std::mutex> lock(txn_mutex_);
        if (!waitWithCancel(lock, txn_cv_, [this]() {
            return txn_coordinator_ready_;
        }, 10000, "AmqpConnection::beginTransaction", xsink)) {
            if (!*xsink) {
                xsink->raiseException("AMQP-TRANSACTION-ERROR",
                    "timed out waiting for transaction coordinator credit");
            }
            return;
        }
    }

    // Step 3: Send Declare message on the coordinator
    if (!scheduleWork([this]() {
        // Build Declare message: body = described(0x31, list())
        pn_link_t* c_link = txn_coordinator_link_;
        static int declare_tag_counter = 0;
        std::string tag = "txn-declare-" + std::to_string(++declare_tag_counter);
        pn_delivery(c_link, pn_dtag(tag.c_str(), tag.size()));

        // Encode Declare body: described type with descriptor 0x31 and empty list
        pn_message_t* msg = pn_message();
        pn_data_t* body = pn_message_body(msg);
        pn_data_put_described(body);
        pn_data_enter(body);
        pn_data_put_ulong(body, 0x31);  // amqp:declare:list descriptor
        pn_data_put_list(body);          // empty list (no global-id)
        pn_data_exit(body);

        // Encode and send
        char buf[512];
        size_t size = sizeof(buf);
        pn_message_encode(msg, buf, &size);
        pn_link_send(c_link, buf, size);
        pn_link_advance(c_link);
        pn_message_free(msg);
    }, xsink)) {
        return;
    }

    // Step 4: Wait for Declared response with txn-id
    {
        std::unique_lock<std::mutex> lock(txn_mutex_);
        if (!waitWithCancel(lock, txn_cv_, [this]() {
            return txn_declare_done_;
        }, 10000, "AmqpConnection::beginTransaction", xsink)) {
            if (!*xsink) {
                xsink->raiseException("AMQP-TRANSACTION-ERROR",
                    "timed out waiting for transaction declaration");
            }
            return;
        }

        if (!txn_error_.empty()) {
            std::string err = txn_error_;
            xsink->raiseException("AMQP-TRANSACTION-ERROR",
                "transaction declaration failed: %s", err.c_str());
            return;
        }
    }

    coordinator_guard.started = true;
    txn_active_ = true;
}

void QoreAmqpConnection::commitTransaction(ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return;
    }

    if (!txn_active_) {
        xsink->raiseException("AMQP-TRANSACTION-ERROR", "no active transaction");
        return;
    }

    discharge(false, xsink);
}

void QoreAmqpConnection::rollbackTransaction(ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return;
    }

    if (!txn_active_) {
        xsink->raiseException("AMQP-TRANSACTION-ERROR", "no active transaction");
        return;
    }

    discharge(true, xsink);
}

void QoreAmqpConnection::discharge(bool fail, ExceptionSink* xsink) {
    if (qore_check_cancel(xsink, "AmqpConnection::discharge")) {
        return;
    }

    // Reset discharge state
    {
        std::lock_guard<std::mutex> lock(txn_mutex_);
        txn_discharge_done_ = false;
        txn_error_.clear();
    }

    // Send Discharge message: described(0x32, list(txn-id, fail))
    proton::binary saved_txn_id = txn_id_;
    if (!scheduleWork([this, fail, saved_txn_id]() {
        pn_link_t* c_link = txn_coordinator_link_;
        static int discharge_tag_counter = 0;
        std::string tag = "txn-discharge-" + std::to_string(++discharge_tag_counter);
        pn_delivery(c_link, pn_dtag(tag.c_str(), tag.size()));

        pn_message_t* msg = pn_message();
        pn_data_t* body = pn_message_body(msg);
        pn_data_put_described(body);
        pn_data_enter(body);
        pn_data_put_ulong(body, 0x32);  // amqp:discharge:list descriptor
        pn_data_put_list(body);
        pn_data_enter(body);
        pn_data_put_binary(body, pn_bytes(saved_txn_id.size(),
            reinterpret_cast<const char*>(saved_txn_id.data())));
        pn_data_put_bool(body, fail);
        pn_data_exit(body);
        pn_data_exit(body);

        char buf[512];
        size_t size = sizeof(buf);
        pn_message_encode(msg, buf, &size);
        pn_link_send(c_link, buf, size);
        pn_link_advance(c_link);
        pn_message_free(msg);
    }, xsink)) {
        return;
    }

    // Wait for discharge confirmation
    {
        std::unique_lock<std::mutex> lock(txn_mutex_);
        if (!waitWithCancel(lock, txn_cv_, [this]() {
            return txn_discharge_done_;
        }, 10000, "AmqpConnection::discharge", xsink)) {
            if (!*xsink) {
                xsink->raiseException("AMQP-TRANSACTION-ERROR",
                    "timed out waiting for transaction %s",
                    fail ? "rollback" : "commit");
            }
            // Transaction state is indeterminate — mark as inactive
            txn_active_ = false;
            txn_id_.clear();
            return;
        }

        if (!txn_error_.empty()) {
            std::string err = txn_error_;
            txn_active_ = false;
            txn_id_.clear();
            xsink->raiseException("AMQP-TRANSACTION-ERROR",
                "transaction %s failed: %s", fail ? "rollback" : "commit",
                err.c_str());
            return;
        }
    }

    txn_active_ = false;
    txn_id_.clear();
}

bool QoreAmqpConnection::inTransaction() const {
    return txn_active_;
}

QoreStringNode* QoreAmqpConnection::createDurableReceiver(const char* address,
        const char* subscription_name, const QoreHashNode* opts,
        const QoreHashNode* filter, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }
    if (qore_check_cancel(xsink, "AmqpConnection::createDurableReceiver")) {
        return nullptr;
    }

    std::string name(subscription_name);
    std::string addr(address);

    // Extract filter options
    std::string selector;
    if (filter) {
        QoreValue v = filter->getKeyValue("selector");
        if (v.getType() == NT_STRING) {
            QoreStringValueHelper s(v);
            selector.assign(s->c_str(), s->size());
        }
    }

    // the work does not reference this stack frame: the thread can give up waiting before it runs
    struct CreateReceiverState : public WorkState {
        std::string name;
    };
    std::shared_ptr<CreateReceiverState> state = std::make_shared<CreateReceiverState>();
    std::string subscription(subscription_name);
    if (!runWork(state, [this, addr, selector, subscription](CreateReceiverState& st) {
        proton::receiver_options ro;
        proton::source_options so;
        so.address(addr);

        // Configure durable subscription
        so.durability_mode(proton::source::UNSETTLED_STATE);
        so.expiry_policy(proton::source::NEVER);

        // Apply JMS selector filter if provided
        if (!selector.empty()) {
            proton::source::filter_map fm;
            proton::symbol filter_key("selector");
            proton::value filter_value;
            proton::codec::encoder enc(filter_value);
            enc << proton::codec::start::described()
                << proton::symbol("apache.org:selector-filter:string")
                << selector
                << proton::codec::finish();
            fm.put(filter_key, filter_value);
            so.filters(fm);
        }

        ro.source(so);
        // Default auto_accept to false so manual disposition works
        ro.auto_accept(false);
        // Use subscription name as the link name for durable subscriptions
        ro.name(subscription);

        proton::receiver r = connection_.open_receiver(addr, ro);
        applyReceiverMaxMessageSize(r);
        st.name = r.name();
        receivers_[st.name] = r;
        {
            std::lock_guard<std::mutex> lock(links_mutex_);
            receiver_names_.insert(st.name);
        }
        // Register for reconnect recovery (durable)
        {
            std::lock_guard<std::mutex> lock(registry_mutex_);
            link_registry_.push_back(LinkInfo{st.name, addr, false, true, subscription,
                false, false, selector, 0, false});
        }
        st.release = [this, name = st.name, addr]() {
            closeReceiverLink(name, addr, true);
        };
    }, 30000, "AmqpConnection::createDurableReceiver", xsink)) {
        if (!*xsink) {
            xsink->raiseException("AMQP-RECEIVER-ERROR",
                "timed out creating durable receiver for '%s'", address);
        }
        return nullptr;
    }

    if (!state->error.empty()) {
        xsink->raiseException("AMQP-RECEIVER-ERROR",
            "failed to create durable receiver for '%s' with subscription '%s': %s",
            address, subscription_name, state->error.c_str());
        return nullptr;
    }
    name = state->name;

    // Wait for the broker to confirm the link attach (see createReceiver()
    // for the rationale).
    bool attached = false;
    {
        std::unique_lock<std::mutex> lock(attach_mutex_);
        if (!waitWithCancel(lock, attach_cv_,
                [&]() { return attached_receivers_.count(name) > 0 || !connected_.load() || closing_.load(); },
                30000, "AmqpConnection::createDurableReceiver", xsink)) {
            lock.unlock();
            // the receiver is not returned, so it is closed
            scheduleRelease(state);
            if (!*xsink) {
                xsink->raiseException("AMQP-RECEIVER-ERROR",
                    "timed out waiting for broker to attach durable receiver "
                    "for '%s' with subscription '%s'",
                    address, subscription_name);
            }
            return nullptr;
        }
        attached = attached_receivers_.count(name) > 0;
    }
    if (!attached) {
        scheduleRelease(state);
        xsink->raiseException("AMQP-CONNECTION-ERROR",
            "connection closed while waiting for broker to attach durable receiver "
            "for '%s' with subscription '%s'",
            address, subscription_name);
        return nullptr;
    }

    return new QoreStringNode(name);
}

void QoreAmqpConnection::closeDurableReceiver(const char* receiver_name, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return;
    }

    std::string name(receiver_name);
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        if (!receiver_names_.erase(name)) {
            xsink->raiseException("AMQP-RECEIVER-ERROR", "receiver '%s' not found", receiver_name);
            return;
        }
    }
    {
        std::lock_guard<std::mutex> lock(attach_mutex_);
        attached_receivers_.erase(name);
    }

    // Close the receiver without detaching (keeps the subscription); on the event thread
    scheduleWork([this, name]() {
        closeReceiverLink(name, std::string(), true);
    }, xsink);
}

void QoreAmqpConnection::unsubscribeDurable(const char* subscription_name, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return;
    }
    if (qore_check_cancel(xsink, "AmqpConnection::unsubscribeDurable")) {
        return;
    }

    std::string name(subscription_name);

    // Check if receiver exists and detach it on the event thread
    bool open_receiver;
    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        open_receiver = receiver_names_.erase(name);
    }
    {
        std::lock_guard<std::mutex> lock(attach_mutex_);
        attached_receivers_.erase(name);
    }
    if (open_receiver && !scheduleWork([this, name]() {
        {
            std::lock_guard<std::mutex> lock(recv_mutex_);
            received_messages_.erase(name);
        }
        auto it = receivers_.find(name);
        if (it == receivers_.end()) {
            return;
        }
        proton::receiver r = it->second;
        receivers_.erase(it);
        // the registry entry of the durable receiver
        {
            std::lock_guard<std::mutex> lock(registry_mutex_);
            for (auto i = link_registry_.begin(); i != link_registry_.end(); ++i) {
                if (i->is_durable && i->subscription_name == name) {
                    link_registry_.erase(i);
                    break;
                }
            }
        }
        r.detach();
    }, xsink)) {
        return;
    }

    // To unsubscribe a durable, we open a receiver with the subscription name
    // and immediately detach it, signaling the broker to remove the subscription
    // the work does not reference this stack frame: the thread can give up waiting before it runs
    std::shared_ptr<WorkState> state = std::make_shared<WorkState>();
    if (!runWork(state, [this, name](WorkState& st) {
        proton::receiver_options ro;
        proton::source_options so;
        so.address(name);
        so.durability_mode(proton::source::UNSETTLED_STATE);
        so.expiry_policy(proton::source::NEVER);
        ro.source(so);
        ro.name(name);

        proton::receiver r = connection_.open_receiver("", ro);
        r.detach();
    }, 30000, "AmqpConnection::unsubscribeDurable", xsink)) {
        if (!*xsink) {
            xsink->raiseException("AMQP-SUBSCRIPTION-ERROR",
                "timed out unsubscribing durable '%s'", subscription_name);
        }
        return;
    }

    if (!state->error.empty()) {
        xsink->raiseException("AMQP-SUBSCRIPTION-ERROR",
            "failed to unsubscribe durable '%s': %s", subscription_name, state->error.c_str());
    }
}

QoreListNode* QoreAmqpConnection::queryAddresses(ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }

    // Send management query for addresses
    ReferenceHolder<QoreHashNode> result(managementRequest("QUERY",
        "org.apache.activemq.artemis:broker", "", xsink), xsink);

    if (*xsink || !result) {
        // Management not supported — return empty list gracefully
        if (*xsink) {
            xsink->clear();
        }
        return new QoreListNode(hashdeclAmqpAddressInfo->getTypeInfo());
    }

    return parseQueryResponse(*result, hashdeclAmqpAddressInfo, buildAddressInfo, xsink);
}

QoreListNode* QoreAmqpConnection::queryQueues(const char* address, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }

    // Send management query for queues
    ReferenceHolder<QoreHashNode> result(managementRequest("QUERY",
        "org.apache.activemq.artemis:queue", address ? address : "", xsink), xsink);

    if (*xsink || !result) {
        if (*xsink) {
            xsink->clear();
        }
        return new QoreListNode(hashdeclAmqpQueueInfo->getTypeInfo());
    }

    ReferenceHolder<QoreListNode> all(
        parseQueryResponse(*result, hashdeclAmqpQueueInfo, buildQueueInfo, xsink), xsink);
    if (*xsink || !all) {
        return new QoreListNode(hashdeclAmqpQueueInfo->getTypeInfo());
    }

    // Client-side filter by address if requested
    if (address && *address) {
        ReferenceHolder<QoreListNode> filtered(
            new QoreListNode(hashdeclAmqpQueueInfo->getTypeInfo()), xsink);
        std::string filter_addr(address);
        for (size_t i = 0; i < all->size(); ++i) {
            QoreValue elem = all->retrieveEntry(i);
            if (elem.getType() == NT_HASH) {
                std::string addr = getStringVal(elem.get<const QoreHashNode>(), "address");
                if (addr == filter_addr) {
                    elem.refSelf();
                    filtered->push(elem, xsink);
                }
            }
        }
        return filtered.release();
    }
    return all.release();
}

QoreHashNode* QoreAmqpConnection::getAddressInfo(const char* address, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }

    ReferenceHolder<QoreHashNode> result(managementRequest("READ",
        "org.apache.activemq.artemis:address", address, xsink), xsink);

    if (*xsink || !result) {
        if (*xsink) {
            xsink->clear();
        }
        return nullptr;
    }

    return buildAddressInfo(*result, xsink);
}

QoreHashNode* QoreAmqpConnection::getQueueInfo(const char* queue, ExceptionSink* xsink) {
    if (!checkConnected(xsink)) {
        return nullptr;
    }

    ReferenceHolder<QoreHashNode> result(managementRequest("READ",
        "org.apache.activemq.artemis:queue", queue, xsink), xsink);

    if (*xsink || !result) {
        if (*xsink) {
            xsink->clear();
        }
        return nullptr;
    }

    return buildQueueInfo(*result, xsink);
}

QoreHashNode* QoreAmqpConnection::managementRequest(const std::string& operation,
        const std::string& type, const std::string& name, ExceptionSink* xsink) {
    // AMQP Management Protocol: send a message to $management address
    // with operation/type in application-properties

    // Create management sender/receiver if not already initialized
    if (!mgmt_initialized_) {
        std::lock_guard<std::mutex> lock(mgmt_mutex_);
        if (!mgmt_initialized_) {
            // the work does not reference this stack frame: the thread can give up waiting before it runs
            std::shared_ptr<WorkState> state = std::make_shared<WorkState>();
            if (!runWork(state, [this](WorkState& st) {
                {
                    std::lock_guard<std::mutex> lock(recv_mutex_);
                    mgmt_reply_address_.clear();
                }
                // Create sender to $management
                mgmt_sender_ = connection_.open_sender("$management");

                // Create dynamic receiver for replies; its address is known when the broker has attached it
                proton::receiver_options ro;
                proton::source_options so;
                so.dynamic(true);
                ro.source(so);
                mgmt_receiver_ = connection_.open_receiver("", ro);
                applyReceiverMaxMessageSize(mgmt_receiver_);
                mgmt_receiver_name_ = mgmt_receiver_.name();
            }, 10000, "AmqpConnection::managementRequest", xsink)) {
                if (!*xsink) {
                    xsink->raiseException("AMQP-MANAGEMENT-ERROR",
                        "timed out initializing management");
                }
                return nullptr;
            }

            if (!state->error.empty()) {
                xsink->raiseException("AMQP-MANAGEMENT-ERROR",
                    "failed to initialize management: %s", state->error.c_str());
                return nullptr;
            }

            // Wait for the address of the reply receiver
            {
                std::unique_lock<std::mutex> lock(recv_mutex_);
                if (!waitWithCancel(lock, recv_cv_, [this]() {
                    return !mgmt_reply_address_.empty() || !connected_;
                }, 10000, "AmqpConnection::managementRequest", xsink) || mgmt_reply_address_.empty()) {
                    if (!*xsink) {
                        xsink->raiseException("AMQP-MANAGEMENT-ERROR",
                            "the broker did not attach the management reply receiver");
                    }
                    return nullptr;
                }
            }
            mgmt_initialized_ = true;
        }
    }

    // Build management request message; the reply is matched to the request by its message ID
    std::string id = "qore-mgmt-" + std::to_string(++mgmt_request_counter_);
    proton::message request;
    request.id(id);
    request.properties().put("operation", operation);
    request.properties().put("type", type);
    if (!name.empty()) {
        request.properties().put("name", name);
    }
    {
        std::lock_guard<std::mutex> lock(recv_mutex_);
        request.reply_to(mgmt_reply_address_);
        mgmt_pending_.insert(id);
    }
    // the request no longer waits when this call returns: a later reply is dropped
    struct PendingRequest {
        QoreAmqpConnection& conn;
        const std::string& id;

        ~PendingRequest() {
            std::lock_guard<std::mutex> lock(conn.recv_mutex_);
            conn.mgmt_pending_.erase(id);
            conn.mgmt_replies_.erase(id);
            conn.mgmt_reply_errors_.erase(id);
        }
    } pending_request{*this, id};

    // Send and wait for response; the work does not reference this stack frame: the thread can give up waiting
    // before it runs
    struct RequestState {
        proton::message request;
        //! set when the request could not be sent; error is set before
        std::atomic<bool> failed{false};
        std::string error;
    };
    std::shared_ptr<RequestState> state = std::make_shared<RequestState>();
    state->request = std::move(request);

    if (!scheduleWork([this, state]() {
        try {
            mgmt_sender_.send(state->request);
        } catch (const std::exception& e) {
            state->error = e.what();
            state->failed = true;
            // wake the thread waiting for the response
            std::lock_guard<std::mutex> lock(recv_mutex_);
            recv_cv_.broadcast();
        }
    }, xsink)) {
        return nullptr;
    }

    // Wait for response with timeout and cooperative cancellation
    proton::message response;
    std::string size_err;
    {
        std::unique_lock<std::mutex> lock(recv_mutex_);
        if (!waitWithCancel(lock, recv_cv_, [this, &state, &id]() {
            return state->failed || mgmt_replies_.count(id) > 0 || mgmt_reply_errors_.count(id) > 0;
        }, 5000, "AmqpConnection::managementRequest", xsink)) {
            // cancelled (exception raised), or timed out: management not supported
            return nullptr;
        }
        if (!state->failed) {
            auto eit = mgmt_reply_errors_.find(id);
            if (eit != mgmt_reply_errors_.end()) {
                size_err = eit->second;
            } else {
                response = mgmt_replies_[id];
            }
        }
    }

    if (!size_err.empty()) {
        xsink->raiseException("AMQP-MESSAGE-TOO-LARGE", "%s", size_err.c_str());
        return nullptr;
    }

    if (state->failed) {
        xsink->raiseException("AMQP-MANAGEMENT-ERROR",
            "management request failed: %s", state->error.c_str());
        return nullptr;
    }

    // Convert response body to QoreHashNode
    QoreValue body = QoreAmqpHelper::protonToQore(response.body(), xsink);
    if (*xsink) {
        body.discard(xsink);
        return nullptr;
    }

    if (body.getType() == NT_HASH) {
        // Transfer the reference directly — QoreValue does not auto-deref
        return body.get<QoreHashNode>();
    }

    // If not a hash, wrap it
    ReferenceHolder<QoreHashNode> result(new QoreHashNode(autoTypeInfo), xsink);
    result->setKeyValue("body", body, xsink);
    return result.release();
}

QoreHashNode* QoreAmqpConnection::getStatistics(ExceptionSink* xsink) {
    ReferenceHolder<QoreHashNode> stats(new QoreHashNode(hashdeclAmqpConnectionStats, xsink), xsink);
    stats->setKeyValue("messages_sent", messages_sent_.load(), xsink);
    stats->setKeyValue("messages_received", messages_received_.load(), xsink);
    stats->setKeyValue("bytes_sent", bytes_sent_.load(), xsink);
    stats->setKeyValue("bytes_received", bytes_received_.load(), xsink);
    stats->setKeyValue("errors", errors_.load(), xsink);

    {
        std::lock_guard<std::mutex> lock(links_mutex_);
        stats->setKeyValue("link_count",
            static_cast<int64>(sender_names_.size() + receiver_names_.size()), xsink);
    }

    int64 since = connected_since_epoch_us_.load();
    if (since > 0) {
        stats->setKeyValue("connected_since",
            DateTimeNode::makeAbsolute(0, since / 1000000,
                static_cast<int>(since % 1000000)),
            xsink);
    }

    if (*xsink) {
        return nullptr;
    }
    return stats.release();
}

void QoreAmqpConnection::pushEvent(const std::string& event_id, const std::string& err) {
    std::lock_guard<std::mutex> lock(event_mutex_);
    if (event_queue_.size() >= MAX_EVENT_QUEUE) {
        event_queue_.pop();  // drop oldest
    }
    auto now = std::chrono::system_clock::now();
    int64 ts = std::chrono::duration_cast<std::chrono::microseconds>(
        now.time_since_epoch()).count();
    event_queue_.push(ConnectionEvent{event_id, err, ts});
}

QoreListNode* QoreAmqpConnection::getConnectionEvents(ExceptionSink* xsink) {
    ReferenceHolder<QoreListNode> list(new QoreListNode(autoHashTypeInfo), xsink);
    std::lock_guard<std::mutex> lock(event_mutex_);
    while (!event_queue_.empty()) {
        ConnectionEvent& ev = event_queue_.front();
        ReferenceHolder<QoreHashNode> h(new QoreHashNode(autoTypeInfo), xsink);
        h->setKeyValue("event", new QoreStringNode(ev.event_id), xsink);
        h->setKeyValue("timestamp",
            DateTimeNode::makeAbsolute(0, ev.timestamp_us / 1000000,
                static_cast<int>(ev.timestamp_us % 1000000)), xsink);
        if (!ev.error.empty()) {
            h->setKeyValue("error", new QoreStringNode(ev.error), xsink);
        }
        list->push(h.release(), xsink);
        event_queue_.pop();
    }
    if (*xsink) {
        return nullptr;
    }
    return list.release();
}

void QoreAmqpConnection::setAutoRecoverLinks(bool recover) {
    auto_recover_links_ = recover;
}

std::string QoreAmqpConnection::generateLinkName(const char* prefix) {
    std::lock_guard<std::mutex> lock(links_mutex_);
    return std::string(prefix) + "-" + std::to_string(++link_counter_);
}

proton::binary QoreAmqpConnection::makeDeliveryTag(const proton::delivery& d, bool unsettled) {
    proton::binary tag = d.tag();
    uint64_t n = ++delivery_tag_count_;
    if (!unsettled) {
        n |= SettledTagFlag;
    }
    for (int shift = 56; shift >= 0; shift -= 8) {
        tag.push_back(static_cast<uint8_t>(n >> shift));
    }
    return tag;
}

bool QoreAmqpConnection::isSettledTag(const BinaryNode* tag) const {
    if (!tag || tag->size() < sizeof(uint64_t)) {
        return false;
    }
    const uint8_t* data = reinterpret_cast<const uint8_t*>(tag->getPtr()) + tag->size() - sizeof(uint64_t);
    uint64_t n = 0;
    for (size_t i = 0; i < sizeof(uint64_t); ++i) {
        n = (n << 8) | data[i];
    }
    if (!(n & SettledTagFlag)) {
        return false;
    }
    // a number that was not given out yet is no tag of this object
    n &= ~SettledTagFlag;
    return n && n <= delivery_tag_count_;
}

bool QoreAmqpConnection::isAutoAccept(const std::string& receiver_name) {
    std::lock_guard<std::mutex> lock(registry_mutex_);
    for (const auto& info : link_registry_) {
        if (!info.is_sender && info.name == receiver_name) {
            return info.auto_accept;
        }
    }
    return false;
}

std::string QoreAmqpConnection::deliveryTagKey(const proton::binary& tag) {
    std::ostringstream oss;
    for (uint8_t b : tag) {
        oss << std::hex << std::setfill('0') << std::setw(2) << static_cast<int>(b);
    }
    return oss.str();
}

std::string QoreAmqpConnection::deliveryTagKey(const BinaryNode* tag) {
    if (!tag || !tag->size()) {
        return "";
    }
    const uint8_t* data = reinterpret_cast<const uint8_t*>(tag->getPtr());
    std::ostringstream oss;
    for (size_t i = 0; i < tag->size(); ++i) {
        oss << std::hex << std::setfill('0') << std::setw(2) << static_cast<int>(data[i]);
    }
    return oss.str();
}

#ifdef DEBUG
// the longest time that the debug hooks wait for the event thread
static constexpr int DebugWaitSeconds = 30;

void QoreAmqpConnection::debugHoldEventThread(ExceptionSink* xsink) {
    {
        std::lock_guard<std::mutex> lock(debug_mutex_);
        if (debug_holding_) {
            xsink->raiseException("AMQP-DEBUG-ERROR", "the event thread is already held");
            return;
        }
        debug_release_ = false;
    }
    if (!scheduleWork([this]() {
        std::unique_lock<std::mutex> lock(debug_mutex_);
        debug_holding_ = true;
        debug_pending_ = 0;
        debug_cv_.notify_all();
        debug_cv_.wait(lock, [this]() { return debug_release_; });
        debug_holding_ = false;
        debug_release_ = false;
    }, xsink)) {
        return;
    }
    std::unique_lock<std::mutex> lock(debug_mutex_);
    if (!debug_cv_.wait_for(lock, std::chrono::seconds(DebugWaitSeconds), [this]() { return debug_holding_; })) {
        xsink->raiseException("AMQP-DEBUG-ERROR", "the event thread was not held within %d seconds",
            DebugWaitSeconds);
    }
}

void QoreAmqpConnection::debugWaitPendingWork(int64 count, ExceptionSink* xsink) {
    std::unique_lock<std::mutex> lock(debug_mutex_);
    if (!debug_holding_) {
        xsink->raiseException("AMQP-DEBUG-ERROR", "the event thread is not held");
        return;
    }
    if (!debug_cv_.wait_for(lock, std::chrono::seconds(DebugWaitSeconds),
            [this, count]() { return debug_pending_ >= count; })) {
        xsink->raiseException("AMQP-DEBUG-ERROR", "only " QLLD " of " QLLD " work items were scheduled within %d "
            "seconds", debug_pending_, count, DebugWaitSeconds);
    }
}

void QoreAmqpConnection::debugReleaseEventThread() {
    std::lock_guard<std::mutex> lock(debug_mutex_);
    if (debug_holding_) {
        debug_release_ = true;
        debug_cv_.notify_all();
    }
}

int64 QoreAmqpConnection::debugCountPendingDeliveries(ExceptionSink* xsink) {
    // the promise is shared with the work item, as the wait can end before the work runs
    std::shared_ptr<std::promise<int64>> count = std::make_shared<std::promise<int64>>();
    std::future<int64> result = count->get_future();
    if (!scheduleWork([this, count]() {
        std::lock_guard<std::mutex> lock(delivery_mutex_);
        count->set_value(static_cast<int64>(std::max(pending_deliveries_.size(), pending_tags_.size())));
    }, xsink)) {
        return 0;
    }
    if (result.wait_for(std::chrono::seconds(DebugWaitSeconds)) != std::future_status::ready) {
        xsink->raiseException("AMQP-DEBUG-ERROR", "the deliveries were not counted within %d seconds",
            DebugWaitSeconds);
        return 0;
    }
    try {
        return result.get();
    } catch (const std::future_error&) {
        // the work was dropped with its promise
        xsink->raiseException("AMQP-DEBUG-ERROR", "the connection was closed before the deliveries were counted");
        return 0;
    }
}

void QoreAmqpConnection::debugCloseOnEventThread(ExceptionSink* xsink) {
    std::mutex m;
    std::condition_variable cv;
    bool ran = false;
    if (!scheduleWork([this, &m, &cv, &ran]() {
            close(nullptr);
            {
                std::lock_guard<std::mutex> lk(m);
                ran = true;
                cv.notify_one();
            }
        }, xsink)) {
        return;
    }
    std::unique_lock<std::mutex> lk(m);
    cv.wait(lk, [&ran]() { return ran; });
}
#endif

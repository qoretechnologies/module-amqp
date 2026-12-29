# -*- mode: qore; indent-tabs-mode: nil -*-
#! @file AmqpDataProviderConnection.qc Connection class for AMQP

/*  AmqpDataProviderConnection.qc Copyright 2026 Qore Technologies, s.r.o.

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

#! Contains all public definitions in the AmqpDataProvider module
public namespace AmqpDataProvider {

#! Connection class for AMQP brokers
/** Supports \c amqp:// (plaintext) and \c amqps:// (TLS) URL schemes.

*/
public class AmqpDataProviderConnection inherits ConnectionProvider::AbstractConnectionWithInfo {
    #! Returns the functional domains of the connection's clients (qoretechnologies/qore#7093)
    /** The clients connect to an AMQP broker
    */
    private final int getConnectionDomainsImpl() {
        return DOM_NETWORK;
    }

    public {
        #! Connection scheme info
        const ConnectionScheme = ConnectionProvider::connection_scheme_presentation("AmqpDataProvider",
            "AmqpDataProviderConnection", "en", <ConnectionSchemeInfo>{
            "display_name": "AMQP 1.0 Connection",
            "short_desc": "Connect to an AMQP 1.0 message broker",
            "desc": "Establishes a connection to an AMQP 1.0 message broker for "
                "sending and receiving messages.\n\n"
                "Supports plaintext (`amqp://`) and TLS-encrypted (`amqps://`) "
                "connections with SASL authentication (credentials in the URL or "
                "configured separately).",
            "cls": Class::forName("AmqpDataProvider::AmqpDataProviderConnection"),
            "schemes": {
                "amqp": True,
                "amqps": True,
            },
            "base_scheme_map": {
                "amqp": "amqp",
                "amqps": "amqps",
            },
            "options": {
                "addresses": <ConnectionOptionInfo>{
                    "display_name": "Addresses",
                    "short_desc": "AMQP addresses to expose as providers",
                    "type": "string",
                    "desc": "Comma-separated list of AMQP addresses (queues or topics) "
                        "to expose as child data providers.\n\n"
                        "Each address supports sending messages and receiving events.",
                    "example_value": "orders,notifications",
                },
                "use_management": <ConnectionOptionInfo>{
                    "display_name": "Auto-discover addresses",
                    "short_desc": "Query the broker for available addresses",
                    "type": "bool",
                    "desc": "When enabled, queries the broker via the AMQP Management "
                        "Protocol to automatically discover available addresses.\n\n"
                        "**Note:** not all brokers support this protocol.",
                    "default_value": False,
                    "allowed_values": (
                        <AllowedValueInfo>{
                            "display_name": "Disabled",
                            "short_desc": "Use manually configured addresses only",
                            "value": False,
                        },
                        <AllowedValueInfo>{
                            "display_name": "Enabled",
                            "short_desc": "Auto-discover addresses from the broker",
                            "value": True,
                        },
                    ),
                },
                "timeout_ms": <ConnectionOptionInfo>{
                    "display_name": "Operation timeout",
                    "short_desc": "Timeout for AMQP operations in milliseconds",
                    "type": "int",
                    "desc": "Maximum time in milliseconds to wait for AMQP operations.\n\n"
                        "Increase for high-latency networks or heavily loaded brokers.",
                    "default_value": 30000,
                    "example_value": 30000,
                },
                "max_message_size": <ConnectionOptionInfo>{
                    "display_name": "Maximum message size",
                    "short_desc": "Maximum incoming AMQP message size in bytes",
                    "type": "int",
                    "desc": "Maximum size in bytes of an incoming AMQP 1.0 message; `0` (default) means no limit.\n\n"
                        "Advertised to the broker on receiver links via the AMQP 1.0 `max-message-size` attach "
                        "property and also enforced on receipt against Qpid Proton's re-encoded message size (which "
                        "can differ by a few bytes from the wire size). An oversized message is rejected (AMQP 1.0 "
                        "`Rejected` outcome, so the broker drops it or moves it to its dead-letter queue) and raises "
                        "`AMQP-MESSAGE-TOO-LARGE`; the limit also applies to management responses such as listing "
                        "addresses or queues.",
                    "default_value": 0,
                },
            },
        });
    }

    #! Creates the AmqpDataProviderConnection object
    /** @param name the connection name
        @param description connection description
        @param url the connection URL (amqp:// or amqps://)
        @param attributes optional connection attributes
        @param options connection options

        @throw CONNECTION-OPTION-ERROR invalid connection option
    */
    constructor(string name, string description, string url, hash<auto> attributes = {},
            hash<auto> options = {})
            : AbstractConnectionWithInfo(name, description, url, attributes, options) {
        checkSizeOptions();
    }

    #! Creates the AmqpDataProviderConnection object from a config hash
    /** @param config connection configuration hash
        @param attr optional connection attributes

        @throw CONNECTION-OPTION-ERROR invalid connection option
    */
    constructor(hash<auto> config, *hash<auto> attr) : AbstractConnectionWithInfo(config, attr) {
        checkSizeOptions();
    }

    #! Validates non-negative size limit options
    private checkSizeOptions() {
        if (exists opts.max_message_size && opts.max_message_size < 0) {
            throw "CONNECTION-OPTION-ERROR", sprintf("connection %y: max_message_size option must not be negative; "
                "got %d", name, opts.max_message_size);
        }
    }

    #! Builds AmqpConnectionOptions from the connection URL and options
    private hash<AmqpConnectionOptions> getAmqpConnectionOptions() {
        hash<AmqpConnectionOptions> conn_opts({"url": url});
        if (self.opts.max_message_size) {
            conn_opts.max_message_size = self.opts.max_message_size;
        }
        return conn_opts;
    }

    #! Returns an AmqpDataProvider for this connection
    DataProvider::AbstractDataProvider getDataProvider() {
        hash<auto!> provider_opts({"url": url});
        if (self.opts.addresses) {
            provider_opts.addresses = self.opts.addresses;
        }
        if (self.opts.use_management) {
            provider_opts.use_management = self.opts.use_management;
        }
        if (self.opts.timeout_ms) {
            provider_opts.timeout_ms = self.opts.timeout_ms;
        }
        if (exists self.opts.max_message_size) {
            provider_opts.max_message_size = self.opts.max_message_size;
        }
        return new AmqpDataProvider(provider_opts);
    }

    #! Returns "amqp"
    string getType() {
        return "amqp";
    }

    #! Returns the ConnectionSchemeInfo for this connection
    private hash<ConnectionSchemeInfo> getConnectionSchemeInfoImpl() {
        return ConnectionScheme;
    }

    #! Returns the underlying connection object
    private Amqp::AmqpClient getImpl(bool connect = True, *hash<auto> rtopts) {
        Amqp::AmqpClient client(getAmqpConnectionOptions());
        if (connect) {
            client.connect();
        }
        return client;
    }

    #! Returns a ping hash for the connection
    private hash<PingInfo> pingImpl() {
        date start = now_us();
        try {
            Amqp::AmqpClient client(getAmqpConnectionOptions());
            client.connect();
            client.close();
            return <PingInfo>{
                "ok": True,
                "time": now_us() - start,
                "info": "OK",
            };
        } catch (hash<ExceptionInfo> ex) {
            return <PingInfo>{
                "ok": False,
                "time": now_us() - start,
                "info": sprintf("%s: %s", ex.err, ex.desc),
            };
        }
    }
}

} # namespace AmqpDataProvider

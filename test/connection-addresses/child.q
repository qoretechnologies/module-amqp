#!/usr/bin/env qore
# Copyright (C) 2026 Qore Technologies, s.r.o.
# SPDX-License-Identifier: MIT
%modern
%requires amqp

# one case of ConnectionAddresses.qtest: child.q <case> [<certificate file> <key file>]; prints the result in one line

const SaslAnonymous = binary("AMQP") + <03010000> + <0000001902010000005340c00c01a309> + binary("ANONYMOUS");
const SaslPlain = binary("AMQP") + <03010000> + <0000001502010000005340c00801a305> + binary("PLAIN");
const SaslOk = <0000001002010000005344c003015000>;
const SaslRefused = <0000001002010000005344c003015001>;
const AmqpOpen = binary("AMQP") + <00010000> + <0000001402000000005310c00701a104> + binary("mock");
const AmqpClose = <0000000c0200000000531845>;
const AmqpForced = <0000002c02000000005318c01f0100531dc01901a316> + binary("amqp:connection:forced");

#! a peer that opens AMQP connections and ends them on request
class Peer {
    public {
        int port;
        #! optional AMQP close frame to send before closing (e.g. AmqpForced)
        *binary close_frame;
        #! when True, close accepted sockets with SO_LINGER {1, 0} to send a TCP RST
        bool tcp_reset = False;
    }

    private {
        Socket s();
        Mutex m();
        Counter done(1);
        bool stopped;
        int n = 0;
        #! the open frames and SASL frames of the clients
        binary received = binary();
        Queue drops();
        bool plain;
        bool tls;
        bool refuse;
    }

    constructor(string address, int port = 0, *string cert, *string key, bool plain = False, bool refuse = False) {
        self.plain = plain;
        self.refuse = refuse;
        tls = exists cert;
        s.bindINET(address, port.toString(), True);
        s.listen(16);
        self.port = s.getSocketInfo().port;
        if (cert) {
            s.setCertificate(new SSLCertificate(ReadOnlyFile::readTextFile(cert)));
            s.setPrivateKey(new SSLPrivateKey(ReadOnlyFile::readTextFile(key)));
        }
        background run();
    }

    #! the number of connections that arrived
    int hits() {
        AutoLock al(m);
        return n;
    }

    private run() {
        on_exit done.dec();
        while (!stopped) {
            *Socket c;
            try {
                c = s.accept(50ms);
            } catch () {
                return;
            }
            if (c) {
                serve(c);
            }
        }
    }

    private serve(Socket c) {
        {
            AutoLock al(m);
            ++n;
        }
        try {
            if (tls) {
                c.upgradeServerToSSL(10s);
            }
            c.recvBinary(8, 10s);
            c.send(plain ? SaslPlain : SaslAnonymous);
            add(c.recvBinary(0, 10s));
            c.send(refuse ? SaslRefused : SaslOk);
            # what the client sent is noted before it can see the connection as open
            c.recvBinary(8, 10s);
            add(c.recvBinary(0, 10s));
            c.send(AmqpOpen);
            while (!stopped && !drops.size()) {
                if (c.isDataAvailable(20ms)) {
                    *binary b = c.recvBinary(0, 1s);
                    if (!b || b.find(<5318>) >= 0) {
                        c.send(AmqpClose);
                        break;
                    }
                }
            }
            if (drops.size()) {
                drops.get();
                if (close_frame) {
                    c.send(close_frame);
                    c.recvBinary(0, 200ms);
                }
            }
        } catch () {
        }
        if (tcp_reset) {
            ENV.AMQP_TEST_RST_PORT = port.toString();
        }
        on_exit if (tcp_reset) {
            remove ENV.AMQP_TEST_RST_PORT;
        }
        c.close();
    }

    private add(binary b) {
        AutoLock al(m);
        received += b;
    }

    bool got(binary b) {
        AutoLock al(m);
        return received.find(b) >= 0;
    }

    #! ends the current connection
    drop() {
        drops.push(True);
    }

    stop() {
        stopped = True;
        done.waitForZero();
        s.close();
    }
}

#! runs code with the given sandbox
auto sub in_sandbox(*SandboxManager sm, code c) {
    if (!sm) {
        return c();
    }
    Program p(PO_NEW_STYLE);
    p.setSandboxManager(sm);
    p.parse("auto sub run(code c) { return c(); }", "sandbox");
    return p.callFunction("run", c);
}

SandboxManager sub policy(*string denied) {
    SandboxManager sm();
    sm.setNetworkDefaultPolicy(True);
    sm.setFilesystemDefaultPolicy(True);
    if (denied) {
        sm.addNetworkDeniedIPRange(denied);
    }
    return sm;
}

#! connects; returns the connection or the exception
hash<auto> sub try_connect(*SandboxManager sm, string url, hash<auto> opts = {}) {
    hash<AmqpConnectionOptions> o = cast<hash<AmqpConnectionOptions>>({"url": url} + opts);
    try {
        AmqpConnection conn = in_sandbox(sm, AmqpConnection sub () {
            AmqpConnection c(o);
            c.connect();
            return c;
        });
        return {"c": conn, "err": "none"};
    } catch (hash<ExceptionInfo> ex) {
        return {"err": ex.err, "desc": ex.desc};
    }
}

#! collects the events of a connection until the condition is true; False after 15 seconds
bool sub wait_for(AmqpConnection c, reference<list<auto>> events, code cond) {
    date end = now_us() + 15s;
    while (now_us() < end) {
        events += c.getConnectionEvents();
        if (cond(events)) {
            return True;
        }
        usleep(5ms);
    }
    return False;
}

int sub count(list<auto> events, string event, string text = "") {
    return (select events, $1.event == event && (text == "" || sprintf("%y", $1).find(text) >= 0)).size();
}

bool sub has(list<auto> events, string event, string text = "") {
    return count(events, event, text) > 0;
}

const Reconnect = {"reconnect": True, "reconnect_delay_ms": 50, "max_reconnect_attempts": 5};

hash<auto> sub run_case(string name) {
    *string cert = ARGV[1];
    *string key = ARGV[2];
    list<auto> ev = ();
    switch (name) {
        # the name has another address at the second lookup
        case "first-connect":
        case "first-connect-reconnect": {
            Peer p("127.0.0.3");
            on_exit p.stop();
            hash<auto> r = try_connect(policy("127.0.0.3/32"), "amqp://change.test:" + p.port,
                name == "first-connect" ? {} : Reconnect);
            if (r.c) {
                r.c.close();
            }
            return {"err": r.err, "hits": p.hits()};
        }
        # the name has another address when the connection is lost (TCP close, TCP RST, or AMQP forced close)
        case "reconnect":
        case "reconnect-reset":
        case "reconnect-forced": {
            Peer p1("127.0.0.1");
            Peer p3("127.0.0.3", p1.port);
            if (name == "reconnect-reset") {
                p1.tcp_reset = True;
            } else if (name == "reconnect-forced") {
                p1.close_frame = AmqpForced;
            }
            hash<auto> r = try_connect(policy("127.0.0.3/32"), "amqp://change.test:" + p1.port, Reconnect);
            p1.drop();
            bool ended = wait_for(r.c, \ev, bool sub (list<auto> e) {
                return has(e, "amqp-error", "NETWORK-ACCESS-DENIED") || p3.hits();
            });
            hash<auto> rv = {"err": r.err, "ended": ended, "denied": count(ev, "amqp-error", "NETWORK-ACCESS-DENIED"),
                "hits1": p1.hits(), "hits3": p3.hits(), "connected": r.c.isConnected()};
            if (name == "reconnect-forced") {
                rv.forced = has(ev, "amqp-error", "amqp:connection:forced");
            }
            delete r.c;
            # the event thread has ended: no other attempt can follow
            rv.after = p1.hits() + p3.hits();
            p1.stop();
            p3.stop();
            return rv;
        }
        # S2: without reconnect, amqp:connection:forced emits amqp-disconnected and never reconnects
        # (tested for both single-address and multi-address sandboxed connections)
        case "forced-no-reconnect": {
            hash<auto> rv;
            foreach hash<auto> spec in (
                {"key": "single", "addr": "127.0.0.1", "host": "same.test"},
                {"key": "multi", "addr": "127.0.0.4", "host": "three.test"},
            ) {
                Peer p(spec.addr);
                p.close_frame = AmqpForced;
                hash<auto> r = try_connect(policy("127.0.0.3/32"), sprintf("amqp://%s:%d", spec.host, p.port));
                r.c.getConnectionEvents();
                p.drop();
                list<auto> lev = ();
                wait_for(r.c, \lev, bool sub (list<auto> e) { return has(e, "amqp-disconnected"); });
                usleep(200ms);
                lev += r.c.getConnectionEvents();
                rv{spec.key + "_err"} = r.err;
                rv{spec.key + "_forced"} = count(lev, "amqp-error", "amqp:connection:forced");
                rv{spec.key + "_disconnected"} = count(lev, "amqp-disconnected");
                rv{spec.key + "_connected"} = r.c.isConnected();
                delete r.c;
                rv{spec.key + "_hits"} = p.hits();
                p.stop();
            }
            return rv;
        }
        # S1: waiting threads are woken and connection is marked lost BEFORE a slow reconnect lookup
        case "wake-before-lookup": {
            Peer p("127.0.0.1");
            p.tcp_reset = True;
            hash<auto> r = try_connect(policy(), "amqp://same.test:" + p.port, Reconnect);
            r.c.getConnectionEvents();
            Queue q();
            Counter done(1);
            background sub () {
                on_exit done.dec();
                try {
                    r.c.createReceiver("wake-test");
                    q.push({"err": "none", "at": now_us()});
                } catch (hash<ExceptionInfo> ex) {
                    q.push({"err": ex.err, "at": now_us()});
                }
            }();
            # Let createReceiver() block on attach_cv_
            usleep(100ms);
            date t0 = now_us();
            p.drop();
            hash<auto> res = q.get(5s);
            int elapsed_ms = (res.at - t0).durationMicroseconds() / 1000;
            bool still_connected = r.c.isConnected();
            list<auto> lev = r.c.getConnectionEvents();
            done.waitForZero(5s);
            delete r.c;
            p.stop();
            return {
                "err": r.err,
                "waiter_err": res.err,
                "woke_before_lookup": elapsed_ms < 700,
                "connected_after_wake": still_connected,
                "saw_error_event": has(lev, "amqp-error"),
            };
        }
        # the address of the first connection is denied later, and the name has another one then
        case "moved": {
            Peer p1("127.0.0.1");
            Peer p3("127.0.0.3", p1.port);
            SandboxManager sm = policy();
            hash<auto> r = try_connect(sm, "amqp://change.test:" + p1.port, Reconnect);
            sm.addNetworkDeniedIPRange("127.0.0.1/32");
            p1.drop();
            bool ok = wait_for(r.c, \ev, bool sub (list<auto> e) { return has(e, "amqp-reconnected"); });
            hash<auto> rv = {"reconnected": ok, "hits1": p1.hits(), "hits3": p3.hits(),
                "name": p3.got(binary("change.test"))};
            r.c.close();
            p1.stop();
            p3.stop();
            return rv;
        }
        # the policy changes, the answer does not
        case "policy-changed": {
            Peer p1("127.0.0.1");
            SandboxManager sm = policy();
            hash<auto> r = try_connect(sm, sprintf("amqp://same.test:%d", p1.port), Reconnect);
            sm.addNetworkDeniedIPRange("127.0.0.1/32");
            p1.drop();
            bool ended = wait_for(r.c, \ev, bool sub (list<auto> e) {
                return has(e, "amqp-error", "NETWORK-ACCESS-DENIED") || has(e, "amqp-reconnected");
            });
            hash<auto> rv = {"ended": ended, "denied": count(ev, "amqp-error", "NETWORK-ACCESS-DENIED")};
            delete r.c;
            rv.hits = p1.hits();
            p1.stop();
            return rv;
        }
        # the address is forbidden while the connection waits for its next attempt: no further connection is opened
        case "policy-changed-in-delay": {
            Peer p1("127.0.0.1");
            SandboxManager sm = policy();
            hash<auto> r = try_connect(sm, sprintf("amqp://same.test:%d", p1.port),
                Reconnect + {"reconnect_delay_ms": 1000});
            p1.drop();
            # the second lookup belongs to the check before the delay
            date end = now_us() + 15s;
            while (now_us() < end
                    && (select ReadOnlyFile::readTextFile(ENV.AMQP_TEST_LOOKUPS).split("\n"), $1 != "").size() < 2) {
                usleep(1ms);
            }
            sm.addNetworkDeniedIPRange("127.0.0.1/32");
            bool ended = wait_for(r.c, \ev, bool sub (list<auto> e) {
                return has(e, "amqp-error", "NETWORK-ACCESS-DENIED") || has(e, "amqp-reconnected");
            });
            hash<auto> rv = {"ended": ended, "denied": count(ev, "amqp-error", "NETWORK-ACCESS-DENIED")};
            delete r.c;
            rv.hits = p1.hits();
            p1.stop();
            return rv;
        }
        # the name has a forbidden address only at the lookup after the delay
        case "moved-in-delay": {
            Peer p1("127.0.0.1");
            Peer p3("127.0.0.3", p1.port);
            hash<auto> r = try_connect(policy("127.0.0.3/32"), sprintf("amqp://later.test:%d", p1.port), Reconnect);
            p1.drop();
            bool ended = wait_for(r.c, \ev, bool sub (list<auto> e) {
                return has(e, "amqp-error", "NETWORK-ACCESS-DENIED") || has(e, "amqp-reconnected");
            });
            hash<auto> rv = {"ended": ended, "denied": count(ev, "amqp-error", "NETWORK-ACCESS-DENIED")};
            delete r.c;
            rv += {"hits1": p1.hits(), "hits3": p3.hits()};
            p1.stop();
            p3.stop();
            return rv;
        }
        # the lookup fails after the connection was lost: automatic reconnection stops cleanly
        # and subsequent send() raises AMQP-CONNECTION-ERROR (never reconnects to a stale address)
        case "policy-changed-lookup-fails":
        case "lookup-fails": {
            Peer p1("127.0.0.1");
            SandboxManager sm = name == "lookup-fails" ? policy("127.0.0.3/32") : policy();
            hash<auto> r = try_connect(sm, "amqp://fails.test:" + p1.port, Reconnect);
            if (name == "policy-changed-lookup-fails") {
                sm.addNetworkDeniedIPRange("127.0.0.1/32");
            }
            p1.drop();
            bool ended = wait_for(r.c, \ev, bool sub (list<auto> e) {
                return has(e, "amqp-error", "failed to resolve hostname") || has(e, "amqp-reconnected");
            });
            string send_err = "none";
            try {
                r.c.send("nonexistent-sender", new AmqpMessage("x"));
            } catch (hash<ExceptionInfo> ex) {
                send_err = ex.err;
            }
            hash<auto> rv = {
                "ended": ended,
                "lookup_err": count(ev, "amqp-error", "failed to resolve hostname"),
                "connected": r.c.isConnected(),
                "send_err": send_err,
            };
            delete r.c;
            rv.hits = p1.hits();
            p1.stop();
            return rv;
        }
        # the peer is at the last of three addresses
        case "last":
        case "last-reconnect": {
            Peer p("127.0.0.4");
            bool re = name == "last-reconnect";
            hash<auto> r = try_connect(policy("127.0.0.3/32"), "amqp://three.test:" + p.port, re ? Reconnect : {});
            hash<auto> rv = {"err": r.err, "hits": p.hits(), "errors": count(r.c.getConnectionEvents(), "amqp-error")};
            p.drop();
            if (re) {
                rv.reconnected = wait_for(r.c, \ev, bool sub (list<auto> e) { return has(e, "amqp-reconnected"); });
                r.c.close();
            } else {
                wait_for(r.c, \ev, bool sub (list<auto> e) { return has(e, "amqp-error"); });
                delete r.c;
                rv.errors_after = count(ev, "amqp-error");
            }
            rv.hits_after = p.hits();
            p.stop();
            return rv;
        }
        # no peer at any address: the number of attempts is limited
        case "none": {
            Peer p("127.0.0.4");
            hash<auto> r = try_connect(policy(), "amqp://three.test:" + p.port,
                {"reconnect": True, "reconnect_delay_ms": 20, "max_reconnect_attempts": 2});
            p.drop();
            p.stop();
            # the connection was lost once, then two rounds over three addresses fail
            bool ended = wait_for(r.c, \ev, bool sub (list<auto> e) {
                return has(e, "amqp-error", "Too many reconnect attempts (2)");
            });
            return {"ended": ended, "errors": count(ev, "amqp-error")};
        }
        # each lookup gives the addresses in another order; the peer is at one of them
        case "order": {
            Peer p("127.0.0.2");
            hash<auto> r = try_connect(policy(), "amqp://order.test:" + p.port, Reconnect);
            p.drop();
            bool ok = wait_for(r.c, \ev, bool sub (list<auto> e) { return has(e, "amqp-reconnected"); });
            hash<auto> rv = {"err": r.err, "reconnected": ok, "hits": p.hits()};
            if (ok) {
                r.c.close();
            }
            p.stop();
            return rv;
        }
        # multi-address reconnect applies reconnect_delay_ms between checked address attempts
        case "no-delay": {
            Peer p("127.0.0.4");
            hash<auto> opts = Reconnect + {"reconnect_delay_ms": 50};
            hash<auto> r = try_connect(policy(), "amqp://three.test:" + p.port, opts);
            p.drop();
            bool ok = wait_for(r.c, \ev, bool sub (list<auto> e) { return has(e, "amqp-reconnected"); });
            hash<auto> rv = {"err": r.err, "reconnected": ok, "hits": p.hits()};
            if (ok) {
                r.c.close();
            }
            p.stop();
            return rv;
        }
        # a refused login is reported at once, and no other address is tried
        case "login-refused": {
            Peer p("127.0.0.1", 0, NOTHING, NOTHING, True, True);
            on_exit p.stop();
            date start = now_us();
            hash<auto> r = try_connect(policy(), "amqp://user:pass@pair.test:" + p.port);
            return {"err": r.err, "refused": r.desc.find("unauthorized-access") >= 0, "hits": p.hits(),
                "in_time": (now_us() - start) < 15s};
        }
        # a policy that allows only the host name
        case "name-allowed": {
            Peer p("127.0.0.1");
            SandboxManager sm();
            sm.setNetworkDefaultPolicy(False);
            sm.addNetworkAllowedHost("same.test");
            hash<auto> r = try_connect(sm, "amqp://same.test:" + p.port);
            hash<auto> d = try_connect(sm, "amqp://127.0.0.1:" + p.port);
            hash<auto> rv = {"err": r.err, "address": d.err, "hits": p.hits()};
            if (r.c) {
                r.c.close();
            }
            p.stop();
            return rv;
        }
        # a host name that the policy does not allow is not looked up
        case "name-denied": {
            Peer p("127.0.0.1");
            on_exit p.stop();
            SandboxManager sm();
            sm.setNetworkDefaultPolicy(False);
            sm.addNetworkAllowedHost("good.test");
            hash<auto> r = try_connect(sm, "amqp://same.test:" + p.port);
            return {"err": r.err, "hits": p.hits()};
        }
        # a reconnection begins with the first address again
        case "first-reconnect": {
            Peer p("127.0.0.1");
            hash<auto> r = try_connect(policy(), "amqp://three.test:" + p.port, Reconnect);
            p.drop();
            bool ok = wait_for(r.c, \ev, bool sub (list<auto> e) { return has(e, "amqp-reconnected"); });
            hash<auto> rv = {"err": r.err, "reconnected": ok, "hits": p.hits()};
            if (ok) {
                r.c.close();
            }
            p.stop();
            return rv;
        }
        case "all-dead": {
            Peer p("127.0.0.1");
            int port = p.port;
            p.stop();
            return {
                "one": try_connect(policy(), "amqp://three.test:" + port).err,
                "two": try_connect(policy(), "amqp://three.test:" + port, Reconnect).err,
            };
        }
        case "scope": {
            return try_connect(policy(), "amqp://scope.test:5672"){"err", "desc"};
        }
        case "ipv6": {
            Peer p("::1");
            on_exit p.stop();
            hash<auto> r = try_connect(policy("127.0.0.0/8"), "amqp://six.test:" + p.port);
            if (r.c) {
                r.c.close();
            }
            hash<auto> l = try_connect(policy("127.0.0.0/8"), "amqp://[::1]:" + p.port);
            if (l.c) {
                l.c.close();
            }
            hash<auto> d = try_connect(policy("::1/128"), "amqp://six.test:" + p.port);
            return {"err": r.err, "literal": l.err, "denied": d.err, "hits": p.hits()};
        }
        # one of two addresses is denied: nothing is connected to
        case "one-denied": {
            Peer p("127.0.0.1");
            on_exit p.stop();
            hash<auto> r = try_connect(policy("127.0.0.3/32"), "amqp://mixed.test:" + p.port);
            return {"err": r.err, "hits": p.hits()};
        }
        # without a sandbox
        case "no-sandbox": {
            Peer p("127.0.0.3");
            on_exit p.stop();
            hash<auto> r = try_connect(NOTHING, "amqp://pair.test:" + p.port, Reconnect);
            p.drop();
            bool ok = wait_for(r.c, \ev, bool sub (list<auto> e) { return has(e, "amqp-reconnected"); });
            r.c.close();
            return {"err": r.err, "reconnected": ok, "hits": p.hits(), "name": p.got(binary("pair.test"))};
        }
        # loss under a policy, then connect() without one to a closed port fails at once with amqp-error
        case "policy-then-plain": {
            Peer p("127.0.0.1");
            int port = p.port;
            AmqpConnection c(cast<hash<AmqpConnectionOptions>>({
                "url": "amqp://change.test:" + port,
                "reconnect": True,
                "max_reconnect_attempts": 100,
                "reconnect_delay_ms": 500,
            }));
            in_sandbox(policy("127.0.0.3/32"), sub () { c.connect(); });
            p.drop();
            bool denied = wait_for(c, \ev, bool sub (list<auto> e) {
                return has(e, "amqp-error", "NETWORK-ACCESS-DENIED");
            });
            p.stop();
            c.getConnectionEvents();
            date t0 = now_us();
            string err2 = "none";
            try {
                c.connect();
            } catch (hash<ExceptionInfo> ex) {
                err2 = ex.err;
            }
            int elapsed_ms = (now_us() - t0).durationMilliseconds();
            list<auto> ev2 = c.getConnectionEvents();
            bool saw_err = has(ev2, "amqp-error");
            c.close();
            return {
                "err": "none",
                "denied": denied,
                "err2": err2,
                "fast": elapsed_ms < 5000,
                "saw_err": saw_err,
            };
        }
        # TLS: the certificate is for good.test; the user name and password of the URL are sent as without a sandbox
        case "tls": {
            hash<auto> rv;
            foreach bool sandboxed in (False, True) {
                *SandboxManager sm = sandboxed ? policy("127.0.0.3/32") : NOTHING;
                string k = sandboxed ? "sandbox" : "plain";
                hash<auto> ssl = {"ssl": <AmqpSslOptions>{"ca_cert": cert}};
                Peer p("127.0.0.1", 0, cert, key, True);
                string url = sprintf("amqps://us%%40er:pa%%2Fss@good.test:%d", p.port);
                hash<auto> r = try_connect(sm, url, ssl + Reconnect);
                rv{k + "_good"} = r.err;
                rv{k + "_login"} = p.got(<00> + binary("us@er") + <00> + binary("pa/ss"));
                rv{k + "_name"} = p.got(binary("good.test"));
                p.drop();
                rv{k + "_reconnected"} = r.c && wait_for(r.c, \ev,
                    bool sub (list<auto> e) { return has(e, "amqp-reconnected"); });
                ev = ();
                if (r.c) {
                    r.c.close();
                }
                rv{k + "_option"} = try_connect(sm, url,
                    ssl + {"sasl": <AmqpSaslOptions>{"username": "other", "password": "pw"}}).err;
                rv{k + "_option_login"} = p.got(<00> + binary("other") + <00> + binary("pw"));
                rv{k + "_wrong"} = try_connect(sm, "amqps://wrong.test:" + p.port, ssl).err;
                p.stop();
            }
            # Mixed-case amqpS:// negotiates TLS (connects to TLS peer, fails against plaintext peer),
            # and invalid schemes such as amqpx:// are rejected at construction
            {
                hash<auto> ssl = {"ssl": <AmqpSslOptions>{"ca_cert": cert}};
                Peer ptls("127.0.0.1", 0, cert, key, True);
                on_exit ptls.stop();
                Peer pplain("127.0.0.1");
                on_exit pplain.stop();
                hash<auto> rt = try_connect(policy("127.0.0.3/32"),
                    sprintf("amqpS://us%%40er:pa%%2Fss@good.test:%d", ptls.port), ssl);
                rv.mixed_case_tls = rt.err;
                if (rt.c) {
                    rt.c.close();
                }
                rv.mixed_case_rejects_plain = try_connect(policy("127.0.0.3/32"),
                    sprintf("amqpS://us%%40er:pa%%2Fss@good.test:%d", pplain.port), ssl).err;
                rv.invalid_scheme = try_connect(policy("127.0.0.3/32"),
                    sprintf("amqpx://us%%40er:pa%%2Fss@good.test:%d", ptls.port), ssl).err;
            }
            return rv;
        }
    }
    throw "CASE", name;
}

try {
    printf("RESULT %y\n", run_case(ARGV[0]));
} catch (hash<ExceptionInfo> ex) {
    printf("ERROR %s: %s (line %d)\n", ex.err, ex.desc, ex.line);
    # the peers may still be running
    exit(1);
}

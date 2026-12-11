// Copyright (c) 2018 Jan Martinec
//
// This software is released under the MIT License.
// https://opensource.org/licenses/MIT

const iconv = require('iconv-lite');

module.exports = function (RED) {

    function PlcComSConfigNode(n) {

        RED.nodes.createNode(this, n);

        var net = require('net');
        var msg;

        this.host = n.host;
        this.port = n.port;
        this.term = decodeURI(n.termination);
        this.connected = false;
        this.connecting = false;
        this.closing = false;
        this.foxtrotNodes = {};

        var node = this;

        // Přidání fronty a časovače do PlcComSConfigNode
        this.sendQueue = [];
        this.queueTimer = null;

        this.processQueue = function () {
            if (!node.connected || node.sendQueue.length === 0) {
                node.queueTimer = null;
                return;
            }

            var msg = node.sendQueue.shift();
            RED.log.debug('PlcComS ← ' + msg);
            
            // Zápis do socketu s respektem k backpressure (plnému bufferu)
            var canContinue = node.connection.write(msg + node.term);
            
            if (canContinue) {
                // Další příkaz odešleme za 15 ms, aby se PLC nezahltilo
                node.queueTimer = setTimeout(node.processQueue, 15);
            } else {
                // Pokud je TCP buffer plný, počkáme na jeho vyprázdnění
                node.connection.once('drain', function () {
                    node.queueTimer = setTimeout(node.processQueue, 15);
                });
            }
        };

        // Upravená funkce writeServer nyní vkládá zprávy do fronty
        this.writeServer = function (msg) {
            node.sendQueue.push(msg);
            if (!node.queueTimer && node.connected) {
                node.processQueue();
            }
        };

        this.registerFoxtrotNode = function (foxtrotNode) {
            RED.log.debug("Registering foxtrot node: " + foxtrotNode.id);
            foxtrotNode.status({ fill: "yellow", shape: "ring", text: "node-red:common.status.connecting" });
            
            // Změna: Ukládáme pod unikátním ID uzlu místo názvu proměnné
            node.foxtrotNodes[foxtrotNode.id] = foxtrotNode;
            
            if (Object.keys(node.foxtrotNodes).length === 1) node.connect();
            if (node.connected) {
                foxtrotNode.status({ fill: "green", shape: "ring", text: "node-red:common.status.connected" });
                if (foxtrotNode.type === 'foxtrot-input') {
                    node.writeServer('EN:' + foxtrotNode.pubvar.name + ' ' + foxtrotNode.pubvar.delta);
                }
                node.writeServer('GET:' + foxtrotNode.pubvar.name);
            }
        }

        this.deregisterFoxtrotNode = function (foxtrotNode, done) {
            // Změna: Mažeme podle ID uzlu
            delete node.foxtrotNodes[foxtrotNode.id];
            
            if (node.closing) return done();
            if (Object.keys(node.foxtrotNodes).length === 0) {
                if (node.connected) {
                    this.connection.once('close', function () { done(); });
                    this.connection.destroy();
                } else {
                    if (this.connection) this.connection.destroy();
                    done();
                }
            } else {
                if (node.connected) {
                    foxtrotNode.status({ fill: "red", shape: "ring", text: "node-red:common.status.disconnected" });
                    
                    // Zkontrolujeme, zda stejnou proměnnou nevyužívá ještě jiný vstupní uzel
                    var stillUsed = Object.values(node.foxtrotNodes).some(function (n) {
                        return n.type === 'foxtrot-input' && n.pubvar.name === foxtrotNode.pubvar.name;
                    });

                    // Příkaz DI (zakázání sledování změn) pošleme jen tehdy, když už proměnnou nikdo nesleduje
                    if (foxtrotNode.type === 'foxtrot-input' && !stillUsed) {
                        node.writeServer('DI:' + foxtrotNode.pubvar.name);
                    }
                }
                done();
            }
        }

        this.setValue = function (pubvar, val) {
            if (!node.connected) return;
            if (val === null || val === undefined) val = "";
            else {
                if (!Buffer.isBuffer(val)) {
                    if (typeof val === "object") val = JSON.stringify(val);
                    else {
                        if (typeof val !== "string") val = String(val);
                    }
                }
            }
            node.writeServer('SET:' + pubvar.name + ',' + val);
        }

                this.process_response = function (response) {
            var [method, params] = response.split(/:(.*)/);
            if (!params) return; // Pojistka proti neúplným zprávám

            switch (method) {
                case 'DIFF':
                case 'GET':
                    var [pubvar, rawValue] = params.split(',');
                    
                    // Projdeme všechny uzly a najdeme ty, které patří k této proměnné
                    Object.values(node.foxtrotNodes).forEach(function (foxtrotNode) {
                        if (foxtrotNode.pubvar.name !== pubvar) return;

                        foxtrotNode.status({ fill: "green", shape: "ring", text: "active" });
                        if (foxtrotNode.type !== 'foxtrot-input') return;

                        var value = rawValue;
                        if (foxtrotNode.format === 'native') {
                            switch (foxtrotNode.pubvar.type) {
                                case "BOOL":
                                    value = value.toLowerCase();
                                    value = (value === "true" || value === "1");
                                    break;
                                default:
                                    if (foxtrotNode.pubvar.type.startsWith("STRING")) {
                                        if (value.charAt(0) === '"' && value.charAt(value.length - 1) === '"') {
                                            value = value.slice(1, -1);
                                        }
                                    } else {
                                        value = Number(value);
                                    }
                            }
                        }
                        foxtrotNode.send({ topic: foxtrotNode.topic, payload: value });
                    });
                    break;

                case 'ERROR':
                    var [code, text] = params.split(/ (.*)/);
                    if (Number(code) === 33) { // Unknown register name
                        var match = text.match(/'([^']+)'/);
                        if (!match) break;
                        var pubvar = match[1];
                        
                        // Označíme jako neplatné všechny uzly s touto proměnnou
                        Object.values(node.foxtrotNodes).forEach(function (foxtrotNode) {
                            if (foxtrotNode.pubvar.name === pubvar) {
                                foxtrotNode.status({ fill: "grey", shape: "ring", text: "invalid" });
                            }
                        });
                    }
                    break;

                case 'WARNING':
                    var [code, text] = params.split(/ (.*)/);
                    if (Number(code) === 250) { // changed public file
                        Object.values(node.foxtrotNodes).forEach(function (foxtrotNode) {
                            if (foxtrotNode.type === 'foxtrot-input') {
                                node.writeServer('EN:' + foxtrotNode.pubvar.name + ' ' + foxtrotNode.pubvar.delta);
                            }
                            node.writeServer('GET:' + foxtrotNode.pubvar.name);
                        });
                    }
                    break;
            }
        }

        this.connect = function () {
            if (node.connected || node.connecting) return;
            node.connecting = true;
            node.connection = net.createConnection(node.port, node.host);

            node.connection.on('connect', function () {
                node.connecting = false;
                node.connected = true;
                
                // Vyčištění případných starých zpráv z fronty před novou inicializací
                node.sendQueue = [];

                Object.keys(node.foxtrotNodes).forEach(function (pubvar) {
                    var foxtrotNode = node.foxtrotNodes[pubvar];
                    foxtrotNode.status({ fill: "green", shape: "ring", text: "node-red:common.status.connected" });
                    
                    // Příkazy se nyní bezpečně zařadí do fronty místo okamžitého odeslání
                    if (foxtrotNode.type === 'foxtrot-input') {
                        node.writeServer('EN:' + foxtrotNode.pubvar.name + ' ' + foxtrotNode.pubvar.delta);
                    }
                    node.writeServer('GET:' + foxtrotNode.pubvar.name);
                });
            });

            node.connection.on('data', function (data) {
                var stringData = iconv.decode(data, 'win1250');
                if (this.restData) {
                    stringData = this.restData + stringData;
                }
                // Použití node.term místo pevného \r\n (s pojistkou pro \r\n)
                var delimiter = node.term || '\r\n';
                var responses = stringData.split(delimiter);
                this.restData = responses.pop();
                
                responses.forEach(response => {
                    if (response.trim() !== '') {
                        RED.log.debug('PlcComS → ' + response);
                        node.process_response(response);
                    }
                });
            });

            node.connection.on('close', function () {
                node.connecting = false;
                node.connected = false;
                
                // Zastavení zpracování fronty při odpojení
                if (node.queueTimer) {
                    clearTimeout(node.queueTimer);
                    node.queueTimer = null;
                }
                node.sendQueue = [];

                Object.keys(node.foxtrotNodes).forEach(function (pubvar) {
                    node.foxtrotNodes[pubvar].status({ fill: "red", shape: "ring", text: "node-red:common.status.disconnected" });
                });
                
                if (!node.closing) {
                    setTimeout(function () {
                        Object.keys(node.foxtrotNodes).forEach(function (pubvar) {
                            node.foxtrotNodes[pubvar].status({ fill: "yellow", shape: "ring", text: "node-red:common.status.connecting" });
                        });
                        node.connect();
                    }, 4000);
                }
            });

            node.connection.on('error', function (error) {
                RED.log.error('PlcComS error: ' + error.message);
                node.connecting = false;
                node.connected = false;
                Object.keys(node.foxtrotNodes).forEach(function (pubvar) {
                    node.foxtrotNodes[pubvar].status({ fill: "blue", shape: "ring", text: "node-red:common.status.error" });
                });
            });
        };

        this.on('close', function (done) {
            node.closing = true;
            if (node.connected) {
                node.connection.once('close', function () {
                    done();
                });
                node.connection.destroy();
            }
            else {
                if (node.connecting) node.connection.destroy();
                done();
            }
        });
    }
    RED.nodes.registerType("plccoms", PlcComSConfigNode);


    function FoxtrotInputNode(config) {
        RED.nodes.createNode(this, config);
        this.plccoms = RED.nodes.getNode(config.plccoms);
        this.pubvar = config.pubvar ? JSON.parse(config.pubvar) : {};
        this.pubvar.delta = config.delta || "";
        this.topic = config.topic || this.pubvar.name || "";
        this.format = config.format || "text";
        var node = this;
        if (this.plccoms && this.pubvar.name) {
            this.plccoms.registerFoxtrotNode(this);
            this.on('close', function (done) {
                // OPRAVENO: Změněno z deregister na deregisterFoxtrotNode
                node.plccoms.deregisterFoxtrotNode(node, done);
            });
        }
    }
    RED.nodes.registerType("foxtrot-input", FoxtrotInputNode);


    function FoxtrotOutputNode(config) {
        RED.nodes.createNode(this, config);
        this.pubvar = config.pubvar ? JSON.parse(config.pubvar) : {};
        this.plccoms = RED.nodes.getNode(config.plccoms);
        var node = this;
        if (this.plccoms && this.pubvar.name) {
            this.plccoms.registerFoxtrotNode(this);
            this.on('input', function (msg) {
                this.plccoms.setValue(node.pubvar, msg.payload);
            });
            this.on('close', function (done) {
                // OPRAVENO: Změněno z deregister na deregisterFoxtrotNode
                node.plccoms.deregisterFoxtrotNode(node, done);
            });
        }
    }
    RED.nodes.registerType("foxtrot-output", FoxtrotOutputNode);


    RED.httpAdmin.get("/pubvarlist", RED.auth.needsPermission('foxtrot-input.read'), function (req, res) {

        RED.log.debug("GET /pubvarlist");

        var net = require('net')
        var connection = net.createConnection(req.query.port, req.query.host);

        var varlist = [];
        var done = function () {
            connection.destroy();
            res.json(varlist);
        }

        connection.on("connect", function (socket) {
            var msg = 'LIST:';
            RED.log.debug('PlcComS ← ' + msg);
            connection.write(msg + decodeURI(req.query.termination));
        });

        connection.on("error", done);

        connection.on("data", function (data) {

            var stringData = iconv.decode(data, 'win1250');

            if (this.restData) {
                stringData = this.restData + stringData;
            }

            var responses = stringData.split('\r\n');

            this.restData = responses.pop(); // would be empty if complete response was received

            responses.forEach(response => {
                RED.log.debug('PlcComS → ' + response);
                [method, params] = response.split(/:(.*)/);
                switch (method) {
                    case 'LIST':
                        var [name, type] = params.split(/,([^\*|^\~]*)/);
                        if (name === '') done();
                        else /*if(varlist.indexOf(v) < 0)*/ varlist.push({ name: name, type: type });
                        break;
                }
            });
        });
    });
}

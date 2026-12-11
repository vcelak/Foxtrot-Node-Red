// Copyright (c) 2018 Jan Martinec
// Copyright (c) 2026 Stanislav Včelka
//
// This software is released under the MIT License.
// https://opensource.org/licenses/MIT

const iconv = require('iconv-lite');

module.exports = function (RED) {
    function PlcComSConfigNode(n) {
        RED.nodes.createNode(this, n);
        var net = require('net');
        this.host = n.host;
        this.port = n.port;
        this.term = decodeURI(n.termination || '%0D%0A');
        this.connected = false;
        this.connecting = false;
        this.closing = false;
        this.foxtrotNodes = {};
        
        this.sendQueue = [];
        this.queueTimer = null;
        var node = this;

        this.processQueue = function () {
            if (!node.connected || node.sendQueue.length === 0) {
                node.queueTimer = null;
                return;
            }

            var msg = node.sendQueue.shift();
            RED.log.debug('PlcComS ← ' + msg);
            
            var canContinue = node.connection.write(msg + node.term);
            
            if (canContinue) {
                node.queueTimer = setTimeout(node.processQueue, 15);
            } else {
                node.connection.once('drain', function () {
                    node.queueTimer = setTimeout(node.processQueue, 15);
                });
            }
        };

        this.writeServer = function (msg, highPriority) {
            if (highPriority) {
                node.sendQueue.unshift(msg);
            } else {
                node.sendQueue.push(msg);
            }
            if (!node.queueTimer && node.connected) {
                node.processQueue();
            }
        };

        this.subscribeAllNodes = function () {
            var enabledVars = new Set();
            var fetchedVars = new Set();

            Object.values(node.foxtrotNodes).forEach(function (foxtrotNode) {
                foxtrotNode.status({ fill: "green", shape: "ring", text: "node-red:common.status.connected" });
                var varName = foxtrotNode.pubvar.name;

                if (foxtrotNode.type === 'foxtrot-input' && !enabledVars.has(varName)) {
                    node.writeServer('EN:' + varName + ' ' + foxtrotNode.pubvar.delta);
                    enabledVars.add(varName);
                }
                if (!fetchedVars.has(varName)) {
                    node.writeServer('GET:' + varName);
                    fetchedVars.add(varName);
                }
            });
        };

        this.registerFoxtrotNode = function (foxtrotNode) {
            RED.log.debug("Registering foxtrot node: " + foxtrotNode.id);
            foxtrotNode.status({ fill: "yellow", shape: "ring", text: "node-red:common.status.connecting" });
            node.foxtrotNodes[foxtrotNode.id] = foxtrotNode;
            
            if (Object.keys(node.foxtrotNodes).length === 1) node.connect();
            if (node.connected) {
                foxtrotNode.status({ fill: "green", shape: "ring", text: "node-red:common.status.connected" });
                if (foxtrotNode.type === 'foxtrot-input') {
                    node.writeServer('EN:' + foxtrotNode.pubvar.name + ' ' + foxtrotNode.pubvar.delta);
                }
                node.writeServer('GET:' + foxtrotNode.pubvar.name);
            }
        };

        this.deregisterFoxtrotNode = function (foxtrotNode, done) {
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
                    var stillUsed = Object.values(node.foxtrotNodes).some(function (n) {
                        return n.type === 'foxtrot-input' && n.pubvar.name === foxtrotNode.pubvar.name;
                    });
                    if (foxtrotNode.type === 'foxtrot-input' && !stillUsed) {
                        node.writeServer('DI:' + foxtrotNode.pubvar.name);
                    }
                }
                done();
            }
        };

        this.setValue = function (pubvar, val) {
            if (!node.connected) return;
            if (val === null || val === undefined) {
                val = "";
            } else if (!Buffer.isBuffer(val)) {
                if (typeof val === "object") val = JSON.stringify(val);
                else if (typeof val !== "string") val = String(val);
            }
            node.writeServer('SET:' + pubvar.name + ',' + val, true);
        };

        this.process_response = function (response) {
            var [method, params] = response.split(/:(.*)/);
            if (!params) return;

            switch (method) {
                case 'DIFF':
                case 'GET':
                    var [pubvar, rawValue] = params.split(',');
                    if (rawValue === undefined) break;

                    Object.values(node.foxtrotNodes).forEach(function (foxtrotNode) {
                        if (foxtrotNode.pubvar.name !== pubvar) return;

                        foxtrotNode.status({ fill: "green", shape: "ring", text: "active" });
                        if (foxtrotNode.type !== 'foxtrot-input') return;

                        var value = rawValue;
                        if (foxtrotNode.format === 'native') {
                            var varType = foxtrotNode.pubvar.type || "";
                            switch (varType) {
                                case "BOOL":
                                    value = value.toLowerCase();
                                    value = (value === "true" || value === "1");
                                    break;
                                default:
                                    if (varType.startsWith("STRING")) {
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
                    if (Number(code) === 33 && text) {
                        var match = text.match(/'([^']+)'/);
                        if (!match) break;
                        var pubvar = match[1];
                        Object.values(node.foxtrotNodes).forEach(function (foxtrotNode) {
                            if (foxtrotNode.pubvar.name === pubvar) {
                                foxtrotNode.status({ fill: "grey", shape: "ring", text: "invalid" });
                            }
                        });
                    }
                    break;

                case 'WARNING':
                    var [code, text] = params.split(/ (.*)/);
                    if (Number(code) === 250) {
                        node.subscribeAllNodes();
                    }
                    break;
            }
        };

        this.connect = function () {
            if (node.connected || node.connecting) return;
            node.connecting = true;
            node.connection = net.createConnection(node.port, node.host);

            node.connection.on('connect', function () {
                node.connecting = false;
                node.connected = true;
                node.sendQueue = [];
                this.restData = "";
                node.subscribeAllNodes();
            });

            node.connection.on('data', function (data) {
                var stringData = iconv.decode(data, 'win1250');
                if (this.restData) {
                    stringData = this.restData + stringData;
                }
                var delimiter = node.term || '
';
                var responses = stringData.split(delimiter);
                this.restData = responses.pop();
                
                responses.forEach(function (response) {
                    if (response.trim() !== '') {
                        RED.log.debug('PlcComS → ' + response);
                        node.process_response(response);
                    }
                });
            });

            node.connection.on('close', function () {
                node.connecting = false;
                node.connected = false;
                if (node.queueTimer) {
                    clearTimeout(node.queueTimer);
                    node.queueTimer = null;
                }
                node.sendQueue = [];

                Object.values(node.foxtrotNodes).forEach(function (foxtrotNode) {
                    foxtrotNode.status({ fill: "red", shape: "ring", text: "node-red:common.status.disconnected" });
                });
                
                if (!node.closing) {
                    setTimeout(function () {
                        Object.values(node.foxtrotNodes).forEach(function (foxtrotNode) {
                            foxtrotNode.status({ fill: "yellow", shape: "ring", text: "node-red:common.status.connecting" });
                        });
                        node.connect();
                    }, 4000);
                }
            });

            node.connection.on('error', function (error) {
                RED.log.error('PlcComS error: ' + error.message);
                node.connecting = false;
                node.connected = false;
                Object.values(node.foxtrotNodes).forEach(function (foxtrotNode) {
                    foxtrotNode.status({ fill: "blue", shape: "ring", text: "node-red:common.status.error" });
                });
            });
        };

        this.on('close', function (done) {
            node.closing = true;
            if (node.queueTimer) {
                clearTimeout(node.queueTimer);
                node.queueTimer = null;
            }
            if (node.connected) {
                node.connection.once('close', function () { done(); });
                node.connection.destroy();
            } else {
                if (node.connecting && node.connection) node.connection.destroy();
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
                node.plccoms.deregisterFoxtrotNode(node, done);
            });
        }
    }
    RED.nodes.registerType("foxtrot-output", FoxtrotOutputNode);

    RED.httpAdmin.get("/pubvarlist", RED.auth.needsPermission('foxtrot-input.read'), function (req, res) {
        RED.log.debug("GET /pubvarlist");
        var net = require('net');
        var connection = net.createConnection(req.query.port, req.query.host);
        var varlist = [];
        var done = function () {
            connection.destroy();
            res.json(varlist);
        };
        connection.on("connect", function () {
            var msg = 'LIST:';
            RED.log.debug('PlcComS ← ' + msg);
            connection.write(msg + decodeURI(req.query.termination || '%0D%0A'));
        });
        connection.on("error", done);
        connection.on("data", function (data) {
            var stringData = iconv.decode(data, 'win1250');
            if (this.restData) {
                stringData = this.restData + stringData;
            }
            var delimiter = decodeURI(req.query.termination || '%0D%0A');
            var responses = stringData.split(delimiter);
            this.restData = responses.pop();
            responses.forEach(function (response) {
                if (response.trim() === '') return;
                RED.log.debug('PlcComS → ' + response);
                var [method, params] = response.split(/:(.*)/);
                if (method === 'LIST' && params !== undefined) {
                    var [name, type] = params.split(/,([^*|^~]*)/);
                    if (name === '') done();
                    else varlist.push({ name: name, type: type });
                }
            });
        });
    });
};

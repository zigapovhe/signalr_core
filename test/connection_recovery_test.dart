import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:signalr_core/signalr_core.dart';
import 'package:test/test.dart';

const rs = '\x1e';

class Policy implements RetryPolicy {
  @override
  int? nextRetryDelayInMilliseconds(RetryContext c) =>
      c.previousRetryCount! > 3 ? null : 100;
}

class Server {
  late HttpServer http;
  final negotiateUris = <Uri>[];
  final received = <String>[];
  final sockets = <WebSocket>[];
  int wsAttempts = 0;
  String Function(int attempt)? serviceUrl; // where the redirect points
  int Function(int attempt)? wsStatus; // 101 or an error
  bool answerHandshake = true;
  String get base => 'http://localhost:${http.port}';

  Future<void> start() async {
    http = await HttpServer.bind('localhost', 0);
    var redirects = 0;
    http.listen((r) async {
      if (r.uri.path == '/logsHub/negotiate') {
        negotiateUris.add(r.uri);
        final n = ++redirects;
        r.response.write(
          jsonEncode({
            'negotiateVersion': 0,
            'url': serviceUrl?.call(n) ?? '$base/client/?hub=logshub',
            'accessToken': 'svc',
            'availableTransports': [],
          }),
        );
        await r.response.close();
      } else if (r.uri.path == '/client/negotiate') {
        r.response.write(
          jsonEncode({
            'negotiateVersion': 0,
            'connectionId': 'c${wsAttempts + 1}',
            'availableTransports': [
              {
                'transport': 'WebSockets',
                'transferFormats': ['Text', 'Binary'],
              },
            ],
          }),
        );
        await r.response.close();
      } else {
        final n = ++wsAttempts;
        final status = wsStatus?.call(n) ?? 101;
        if (status != 101) {
          r.response.statusCode = status;
          await r.response.close();
          return;
        }
        final ws = await WebSocketTransformer.upgrade(r);
        sockets.add(ws);
        ws.listen((d) {
          received.add(d as String);
          if (d.contains('"protocol"') && answerHandshake) ws.add('{}$rs');
        });
      }
    });
  }
}

void main() {
  late Server s;
  late HubConnection hub;
  final logs = <String>[];
  setUp(() async {
    logs.clear();
    s = Server();
    await s.start();
    hub =
        (HubConnectionBuilder()
              ..withUrl(
                '${s.base}/logsHub',
                HttpConnectionOptions(
                  transport: HttpTransportType.webSockets,
                  accessTokenFactory: () async => 'user-token',
                  logging: (l, m) => logs.add(m),
                ),
              )
              ..reconnectPolicy = Policy())
            .build();
  });
  tearDown(() => s.http.close(force: true));

  Future<bool> reconnected({Duration wait = const Duration(seconds: 4)}) async {
    final c = Completer<bool>();
    hub.onreconnected((_) {
      if (!c.isCompleted) c.complete(true);
    });
    return c.future.timeout(wait, onTimeout: () => false);
  }

  test('baseline: connects and receives', () async {
    await hub.start();
    final got = Completer<List?>();
    hub.on('OnLogDeleted', got.complete);
    s.sockets.last.add('{"type":1,"target":"OnLogDeleted","arguments":[5]}$rs');
    expect(await got.future, [5]);
  });
  test('socket dropped -> reconnects', () async {
    await hub.start();
    final r = reconnected();
    await s.sockets.last.close(1001);
    expect(await r, true);
  });
  test('server Close with allowReconnect -> reconnects', () async {
    await hub.start();
    final r = reconnected();
    s.sockets.last.add('{"type":7,"error":"restart","allowReconnect":true}$rs');
    expect(await r, true, reason: 'state ${hub.state}');
  });
  test(
    'websocket unreachable once while reconnecting -> next attempt works',
    () async {
      await hub.start();
      // negotiate works, the socket itself can't be opened on the first retry
      var first = true;
      // the service answers negotiate, then the socket connection is reset
      final real = await HttpServer.bind('localhost', 0);
      real.listen((r) async {
        if (r.uri.path.endsWith('negotiate')) {
          r.response.write(
            jsonEncode({
              'negotiateVersion': 0,
              'connectionId': 'x',
              'availableTransports': [
                {
                  'transport': 'WebSockets',
                  'transferFormats': ['Text'],
                },
              ],
            }),
          );
          await r.response.close();
        } else {
          (await r.response.detachSocket(writeHeaders: false)).destroy();
        }
      });
      s.serviceUrl = (n) {
        if (first) {
          first = false;
          return 'http://localhost:${real.port}/client/?hub=l';
        }
        return '${s.base}/client/?hub=logshub';
      };
      final r = reconnected();
      await s.sockets.last.close(1001);
      final ok = await r;
      real.close(force: true);
      expect(ok, true, reason: 'state ${hub.state}');
    },
  );
  test(
    'first start: websocket unreachable -> start() fails instead of hanging',
    () async {
      final real = await HttpServer.bind('localhost', 0);
      real.listen((r) async {
        if (r.uri.path.endsWith('negotiate')) {
          r.response.write(
            jsonEncode({
              'negotiateVersion': 0,
              'connectionId': 'x',
              'availableTransports': [
                {
                  'transport': 'WebSockets',
                  'transferFormats': ['Text'],
                },
              ],
            }),
          );
          await r.response.close();
        } else {
          (await r.response.detachSocket(writeHeaders: false)).destroy();
        }
      });
      s.serviceUrl = (_) => 'http://localhost:${real.port}/client/?hub=l';
      Object? err;
      try {
        await hub.start()!.timeout(const Duration(seconds: 4));
      } catch (e) {
        err = e;
      }
      real.close(force: true);
      expect(err, isNot(isA<TimeoutException>()), reason: 'state ${hub.state}');
    },
  );
  test(
    'upgrade answered with 503 once while reconnecting -> recovers',
    () async {
      await hub.start();
      s.wsStatus = (n) => n == 2 ? 503 : 101;
      final r = reconnected();
      await s.sockets.last.close(1001);
      expect(await r, true, reason: 'state ${hub.state}');
    },
  );
  test('message with headers is delivered', () async {
    await hub.start();
    final got = Completer<List?>();
    hub.on('x', got.complete);
    s.sockets.last.add(
      '{"type":1,"headers":{"a":"b"},"target":"x","arguments":[1]}$rs',
    );
    expect(await got.future.timeout(const Duration(seconds: 2)), [1]);
  });
  test('silent server -> timeout -> reconnects', () async {
    hub.serverTimeoutInMilliseconds = 500;
    await hub.start();
    expect(await reconnected(), true);
  });
  test('negotiate asks for version 1 like the official client', () async {
    await hub.start();
    expect(s.negotiateUris.first.queryParameters['negotiateVersion'], '1');
  });
  test('server asks for a result -> connection stays up', () async {
    await hub.start();
    hub.on('x', (_) {});
    s.sockets.last.add(
      '{"type":1,"invocationId":"7","target":"x","arguments":[]}$rs',
    );
    await Future.delayed(const Duration(milliseconds: 500));
    expect(hub.state, HubConnectionState.connected);
  });
  test('one failing handler does not stop the others', () async {
    await hub.start();
    var second = false;
    hub.on('x', (_) => throw StateError('boom'));
    hub.on('x', (_) => second = true);
    s.sockets.last.add('{"type":1,"target":"x","arguments":[]}$rs');
    await Future.delayed(const Duration(milliseconds: 300));
    expect(second, true);
  });
  test('token is not written to the log', () async {
    await hub.start();
    expect(logs.where((l) => l.contains('access_token=')), isEmpty);
  });
  test('token is not in the log or the error when the socket cannot be opened',
      () async {
    final real = await HttpServer.bind('localhost', 0);
    addTearDown(() => real.close(force: true));
    real.listen((r) async {
      if (r.uri.path.endsWith('negotiate')) {
        r.response.write(
          jsonEncode({
            'negotiateVersion': 0,
            'connectionId': 'x',
            'availableTransports': [
              {
                'transport': 'WebSockets',
                'transferFormats': ['Text'],
              },
            ],
          }),
        );
        await r.response.close();
      } else {
        (await r.response.detachSocket(writeHeaders: false)).destroy();
      }
    });
    s.serviceUrl = (_) => 'http://localhost:${real.port}/client/?hub=l';
    Object? error;
    try {
      await hub.start();
    } catch (e) {
      error = e;
    }
    expect(error, isNotNull);
    expect([...logs, '$error'].where((l) => l.contains('access_token=')), isEmpty);
  });
  test('send queue stopped right after a send', () async {
    final q = TransportSendQueue(transport: _Fake());
    q.send('a').ignore();
    expect(() => q.stop(), returnsNormally);
  });
}

class _Fake implements Transport {
  @override
  OnClose? onclose;
  @override
  OnReceive? onreceive;
  @override
  Future<void> connect(String? u, f) async {}
  @override
  Future<void> send(d) async {}
  @override
  Future<void> stop() async {}
}

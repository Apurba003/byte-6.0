// just_audio's stream source API is marked experimental; the version is pinned.
// ignore_for_file: experimental_member_use
import 'dart:async';
import 'dart:io';

import 'package:just_audio/just_audio.dart';

/// Plays a YouTube stream by fetching it in bounded pieces.
///
/// The server paces an open-ended download to about playback speed, so a
/// single long request has no slack: one hiccup on mobile data and the
/// player runs dry halfway through the song. Asking for the file a piece at a
/// time (each piece arrives at full speed) keeps a buffer ahead, and a piece
/// that fails on the network is simply asked for again. An HTTP refusal (403,
/// an expired link) is passed on so the player fetches a fresh link.
class ChunkedHttpSource extends StreamAudioSource {
  final Uri url;
  final int length;
  final String mime;
  final String? userAgent;

  /// Bytes per request.
  final int chunk;

  /// Tries per piece on network errors.
  final int tries;

  /// Opens connections (tests swap it). Null = shared client.
  final HttpClient Function()? clientFactory;

  /// 5.0.1: sab chunked source ek hi HttpClient share karte hain —
  /// pehle har source/piece-run naya client = naya TLS handshake
  /// gaane ki shuruaat par. Shared client kabhi force-close nahi
  /// hota; cancel par sirf woh ek request abort hoti hai.
  static HttpClient? _shared;
  static HttpClient get sharedClient => _shared ??= HttpClient()..connectionTimeout = const Duration(seconds: 7);

  ChunkedHttpSource(
    this.url, {
    required this.length,
    required this.mime,
    this.userAgent,
    this.chunk = 1 << 18, // 256 KB piece (pehla piece 64 KB, neeche dekho)
    // 5.0.1: retry 6 -> 2 (kul 3 attempt). Dead link par 6 retry
    // x timeout gaane ko minute bhar atka deta tha; 2 retry ke
    // baad fresh link recovery jaldi aati hai. Drop-resume phir
    // bhi do baar sambhalta hai.
    this.tries = 2,
    HttpClient Function()? client,
    super.tag,
  }) : clientFactory = client;

  String get _contentType {
    final i = mime.indexOf(';');
    return (i < 0 ? mime : mime.substring(0, i)).trim();
  }

  @override
  Future<StreamAudioResponse> request([int? start, int? end]) async {
    final from = (start ?? 0).clamp(0, length);
    final to = (end ?? length).clamp(from, length);
    return StreamAudioResponse(
      rangeRequestsSupported: true,
      sourceLength: start != null || end != null ? length : null,
      contentLength: to - from,
      offset: start != null ? from : null,
      contentType: _contentType,
      stream: pieces(from, to),
    );
  }

  /// The bytes [from]..[to] (exclusive), fetched piece by piece.
  /// 5.0.1 (ruk-ruk): piece ke bytes aate hi player ko jaate hain
  /// (32 KB slices), poora 256 KB piece complete hone ka wait nahi.
  /// Pehle slow net par pehla byte hi piece-complete par milta tha:
  /// 512 kbps par start/rebuffer mein ~4 s ka khaali gap, aur buffer
  /// 256 KB ke bursts mein badhta tha — beech mein dry. Ab buffer
  /// net ki speed se naram badhta hai. Sequential pieces: parallel
  /// pipeline slow net par current piece ki speed aadhi kar deta
  /// tha; boundary ki request latency buffer-ahead sambhal leta hai
  /// (consumer aage padhta rehta hai). Sirf 206 accepted hai — 200
  /// (range ignore) matlab server poori file bhej raha hai, use
  /// skip/drain karne mein bandwidth aur samay dono barbaad;
  /// refusal par fresh link / plain fallback aata hai.
  Stream<List<int>> pieces(int from, int to) {
    final ownClient = clientFactory != null;
    final http = ownClient ? (clientFactory!()..connectionTimeout = const Duration(seconds: 7)) : sharedClient;
    var cancelled = false;
    HttpClientRequest? inFlight;
    var buffered = 0;
    late StreamController<List<int>> ctl;

    Future<void> emit(List<int> data) async {
      var off = 0;
      while (off < data.length && !cancelled) {
        // Consumer se ek piece se zyada aage mat bhago
        // (memory/bandwidth); player buffer bhara ho toh rukho.
        while (buffered > chunk && !cancelled) {
          await Future<void>.delayed(const Duration(milliseconds: 20));
        }
        if (cancelled) return;
        final end = (off + 32768).clamp(off, data.length);
        final slice = data.sublist(off, end);
        buffered += slice.length;
        ctl.add(slice);
        off = end;
      }
    }

    /// Ek piece [at]..[last] stream karte hue laao; network error
    /// par wahi se dobara jaha tak player ko ja chuka hai (gap/
    /// repeat nahi). Kitne bytes diye, woh return. Refusal upar.
    Future<int> fetchPiece(int at, int last) async {
      var delivered = 0;
      var attempt = 0;
      while (true) {
        attempt++;
        try {
          final req = await http.getUrl(url);
          inFlight = req;
          if (cancelled) {
            // Orphan: consumer ja chuka, request hawa mein na rahe.
            try {
              req.abort();
            } catch (_) {}
            return delivered;
          }
          if (userAgent != null) req.headers.set(HttpHeaders.userAgentHeader, userAgent!);
          req.headers.set(HttpHeaders.rangeHeader, 'bytes=${at + delivered}-$last');
          final res = await req.close().timeout(const Duration(seconds: 8));
          if (res.statusCode != 206) {
            unawaited(res.listen((_) {}, onError: (_) {}).cancel());
            throw StreamRefused(res.statusCode);
          }
          var gotThisTry = 0;
          await for (final data in res.timeout(const Duration(seconds: 7))) {
            if (cancelled) return delivered;
            final room = last + 1 - (at + delivered);
            if (room <= 0) break;
            final take = data.length > room ? data.sublist(0, room) : data;
            delivered += take.length;
            gotThisTry += take.length;
            await emit(take);
            if (cancelled) return delivered;
          }
          if (gotThisTry == 0 && delivered == 0) throw const SocketException('empty piece');
          return delivered;
        } on StreamRefused {
          rethrow;
        } catch (_) {
          if (cancelled) return delivered;
          if (attempt > tries) rethrow; // tries = retries, pehla attempt alag
          await Future<void>.delayed(Duration(milliseconds: 300 * attempt));
        }
      }
    }

    Future<void> produce() async {
      try {
        var at = from;
        var first = true;
        while (at < to && !cancelled) {
          // 5.0.1: pehla piece 64 KB — pehla sound jaldi, phir
          // 256 KB pieces buffer aage bharein. Seek par bhi pehla
          // piece chhota (wahi start-latency wala fayda).
          final size = first && chunk > 65536 ? 65536 : chunk;
          first = false;
          final last = (at + size).clamp(at, to) - 1;
          final n = await fetchPiece(at, last);
          if (cancelled) return;
          if (n <= 0) throw const SocketException('empty piece');
          at += n;
        }
        if (!cancelled) await ctl.close();
      } catch (e, st) {
        if (!cancelled) ctl.addError(e, st);
        if (!cancelled) await ctl.close();
      } finally {
        inFlight = null;
        if (ownClient) http.close(force: true);
      }
    }

    ctl = StreamController<List<int>>(
      onListen: () => unawaited(produce()),
      onCancel: () {
        cancelled = true;
        // 5.0.1 orphan cancel: chalti request abort, shared client
        // zinda rahe (dusre gaane usi par hain).
        try {
          inFlight?.abort();
        } catch (_) {}
        if (ownClient) http.close(force: true);
      },
    );
    // Consumer jitna padhe, buffered utna ghate — prefetch gate isi se.
    return ctl.stream.map((d) {
      buffered -= d.length;
      return d;
    });
  }
}

/// The server refused the link (403 / 410 …): it needs a fresh one.
class StreamRefused implements Exception {
  final int status;
  const StreamRefused(this.status);
  @override
  String toString() => 'Response code: $status';
}

/// 4.0.2: catalogue link ki asal length (range probe bytes=0-0) —
/// catalogue pehla source hai sab platform par, par pehle plain URI
/// bajta tha: ek lambi request, net hiccup = ruk-ruk, koi piece
/// retry nahi. Length mile toh wahi link ChunkedHttpSource se
/// bajta hai (YouTube backup jaisa). Fail ho toh null — plain URI
/// fallback, gaana kabhi probe ki wajah se nahi rukta.
Future<int?> probeContentLength(Uri url,
    {String? userAgent, Duration timeout = const Duration(seconds: 6)}) async {
  final http = ChunkedHttpSource.sharedClient;
  HttpClientRequest? req0;
  // 5.0.1: kul deadline [timeout] hai (first-play bounded probe
  // <=1.5 s). Pehle har stage 6 s tha aur caller ka .timeout sirf
  // wait chhodta tha — probe request background mein bajte gaane
  // se bandwidth ladti rehti thi. Ab deadline par finally abort.
  final sw = Stopwatch()..start();
  Duration left() {
    final r = timeout - sw.elapsed;
    return r.isNegative ? Duration.zero : r;
  }

  try {
    final req = await http.getUrl(url).timeout(left());
    req0 = req;
    if (userAgent != null) req.headers.set(HttpHeaders.userAgentHeader, userAgent);
    req.headers.set(HttpHeaders.rangeHeader, 'bytes=0-0');
    final res = await req.close().timeout(left());
    final cr = res.headers.value(HttpHeaders.contentRangeHeader);
    // 4.0.3: sirf 206 accepted. 200 aaye toh drain NAHI — poori file
    // kheench kar probe karna hi ruk-ruk tha; abort karke plain URI
    // fallback (finally mein force close).
    if (res.statusCode != 206) {
      unawaited(res.listen((_) {}, onError: (_) {}).cancel());
      return null;
    }
    unawaited(res.listen((_) {}, onError: (_) {}).cancel());
    if (cr != null) {
      final m = RegExp(r'/(\d+)$').firstMatch(cr.trim());
      if (m != null) return int.parse(m.group(1)!);
    }
    return null;
  } catch (_) {
    return null;
  } finally {
    try {
      req0?.abort();
    } catch (_) {}
  }
}

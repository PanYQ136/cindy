import { RealtimeProtocolAdapter } from './realtimeProtocol.js';
import { RealtimeGuideUpdate } from './realtimeGuideUpdate.js';
import type { RealtimeVoiceGuide } from '../../shared/realtimeVoice.js';
import WebSocket from 'ws';
import type { RealtimeConnection } from './realtimeModels.js';
import { connectRealtimeSocket } from './realtimeSocket.js';
import { SpeechError } from './speechError.js';
import { applyRealtimeVoiceGuide, DEFAULT_OPENAI_REALTIME_SPEED } from '../../shared/realtimeVoice.js';

const SAMPLE_RATE = 24_000;
const MAX_BYTES = SAMPLE_RATE * 2 * 60;

/** One text turn on the selected realtime model. No audio input or companion context. */
export class RealtimeVoicePreview {
  private socket?: WebSocket;
  private reader?: ReadableStreamDefaultReader<ArrayBuffer>;
  private first?: ArrayBuffer;
  private guideUpdate?: RealtimeGuideUpdate;

  constructor(
    private readonly binding: RealtimeConnection,
    private readonly model: string,
    private readonly assertCurrent: () => void,
    private readonly refreshGuide?: () => Promise<RealtimeVoiceGuide>,
    private readonly gateway = false,
  ) {}

  async start({ voice, speed, text }: { voice: string; speed?: number; text: string }) {
    const adapter = new RealtimeProtocolAdapter(this.binding.protocol);
    const socket = await connectRealtimeSocket(this.binding, this.assertCurrent);
    this.socket = socket;
    let received = 0;
    let requested = false;
    let ended = false;
    let retriedWithoutSpeed = false;
    let guide = this.binding.realtimeVoice;
    let requestedSpeed: number | undefined;
    const stream = new ReadableStream<ArrayBuffer>({
      start: (controller) => {
        const finish = (error?: Error) => {
          if (ended) return;
          ended = true;
          this.guideUpdate?.stop();
          if (error) controller.error(error);
          else controller.close();
          socket.terminate();
        };
        const send = (event: object) => {
          this.assertCurrent();
          socket.send(adapter.encode(event));
        };
        const sendUpdate = (omitSpeed = false) => {
          const selected = applyRealtimeVoiceGuide({ voice, ...(speed !== undefined ? { speed } : {}) }, guide);
          requestedSpeed = omitSpeed ? undefined : guide
            ? selected.speed ?? guide.speed?.default
            : !this.gateway && this.binding.protocol === 'openai-realtime' ? selected.speed ?? DEFAULT_OPENAI_REALTIME_SPEED : undefined;
          const update = adapter.start({
            kind: 'preview',
            model: this.model,
            voice: this.gateway && !guide ? undefined : selected.voice,
            ...(guide && { realtimeVoice: guide }),
            ...(requestedSpeed !== undefined ? { speed: requestedSpeed } : {}),
          });
          send(this.guideUpdate?.tag(update) ?? update);
        };
        if (this.refreshGuide) {
          this.guideUpdate = new RealtimeGuideUpdate({
            refresh: this.refreshGuide,
            resend: next => {
              if (socket.readyState !== WebSocket.OPEN) return false;
              guide = next;
              sendUpdate();
              return true;
            },
            fail: finish,
          });
        }
        const disconnected = (code?: number) => {
          const guideError = !requested && socket.readyState !== WebSocket.OPEN
            ? this.guideUpdate?.disconnected(code) : undefined;
          finish(guideError ?? new SpeechError('request'));
        };
        socket.on('error', () => disconnected());
        socket.on('close', disconnected);
        socket.once('open', () => {
          try {
            sendUpdate();
          } catch {
            finish(new SpeechError('unavailable'));
          }
        });
        socket.on('message', (raw) => {
          if (ended) return;
          try {
            this.assertCurrent();
            const event = adapter.decode(raw.toString());
            if (!requested && this.guideUpdate?.handleError(event)) return;
            if (event.type === 'session.updated' && !requested) {
              this.guideUpdate?.acknowledge();
              requested = true;
              send({
                type: 'conversation.item.create',
                item: {
                  type: 'message',
                  role: 'user',
                  content: [
                    {
                      type: 'input_text',
                      text: 'Read this sample aloud exactly as written: ' + text,
                    },
                  ],
                },
              });
              send({ type: 'response.create' });
            } else if (
              requested &&
              event.type === 'response.audio.delta'
            ) {
              if (typeof event.delta !== 'string' || !/^[A-Za-z0-9+/]+={0,2}$/.test(event.delta))
                throw new Error('invalid_audio');
              const pcm = Buffer.from(event.delta, 'base64');
              received += pcm.length;
              if (!pcm.length || pcm.length % 2 || received > MAX_BYTES)
                throw new Error('invalid_audio');
              controller.enqueue(Uint8Array.from(pcm).buffer);
            } else if (event.type === 'response.done') {
              finish(
                received && event.response?.status === 'completed'
                  ? undefined
                  : new SpeechError('request'),
              );
            } else if (event.type === 'error') {
              if (
                !requested &&
                !this.guideUpdate?.attempted &&
                requestedSpeed !== undefined &&
                !retriedWithoutSpeed &&
                (event.error?.type === 'invalid_request_error' ||
                  String(event.error?.param ?? '').includes('speed'))
              ) {
                retriedWithoutSpeed = true;
                sendUpdate(true);
                return;
              }
              finish(new SpeechError('request'));
            }
          } catch {
            finish(new SpeechError('request'));
          }
        });
      },
      cancel: () => {
        ended = true;
        this.guideUpdate?.stop();
        socket.terminate();
      },
    });
    this.reader = stream.getReader();
    const first = await this.reader.read();
    this.assertCurrent();
    if (first.done) throw new SpeechError('cancelled');
    this.first = first.value;
    return { sampleRate: SAMPLE_RATE };
  }

  async read() {
    this.assertCurrent();
    if (this.first) {
      const pcm = this.first;
      this.first = undefined;
      return { pcm, done: false };
    }
    if (!this.reader) throw new SpeechError('cancelled');
    const { value, done } = await this.reader.read();
    this.assertCurrent();
    return { pcm: value ?? new ArrayBuffer(0), done };
  }

  cancel() {
    this.first = undefined;
    this.guideUpdate?.stop();
    void this.reader?.cancel().catch(() => undefined);
    this.socket?.terminate();
  }
}

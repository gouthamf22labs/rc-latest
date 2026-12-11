/**
 * ┌──────────────────────────────────────────────────────────────────────────────┐
 * │ @author jrCleber                                                             │
 * │ @filename whatsapp.service.ts                                                │
 * │ Developed by: Cleber Wilson                                                  │
 * │ Creation date: Nov 27, 2022                                                  │
 * │ Contact: contato@codechat.dev                                                │
 * ├──────────────────────────────────────────────────────────────────────────────┤
 * │ @copyright © Cleber Wilson 2022. All rights reserved.                        │
 * │ Licensed under the Apache License, Version 2.0                               │
 * │                                                                              │
 * │  @license "https://github.com/code-chat-br/whatsapp-api/blob/main/LICENSE"   │
 * │                                                                              │
 * │ You may not use this file except in compliance with the License.             │
 * │ You may obtain a copy of the License at                                      │
 * │                                                                              │
 * │    http://www.apache.org/licenses/LICENSE-2.0                                │
 * │                                                                              │
 * │ Unless required by applicable law or agreed to in writing, software          │
 * │ distributed under the License is distributed on an "AS IS" BASIS,            │
 * │ WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.     │
 * │                                                                              │
 * │ See the License for the specific language governing permissions and          │
 * │ limitations under the License.                                               │
 * │                                                                              │
 * │ @class                                                                       │
 * │ @constructs WAStartupService                                                 │
 * │ @param {ConfigService} configService                                         │
 * | @param {EventEmitter2} eventEmitter                                          │
 * │ @param {RepositoryBroker} repository                                         │
 * │ @param {RedisCache} cache                                                    │
 * ├──────────────────────────────────────────────────────────────────────────────┤
 * │ @important                                                                   │
 * │ For any future changes to the code in this file, it is recommended to        │
 * │ contain, together with the modification, the information of the developer    │
 * │ who changed it and the date of modification.                                 │
 * └──────────────────────────────────────────────────────────────────────────────┘
 */

import { ackStatusStanzas, shouldAckStatus } from '../../utils/status-ack';
import makeWASocket, {
  AnyMessageContent,
  BaileysEventMap,
  Browsers,
  BufferedEventData,
  CacheStore,
  Chat,
  ConnectionState,
  Contact,
  delay,
  DisconnectReason,
  downloadMediaMessage,
  extractImageThumb,
  generateWAMessageFromContent,
  encodeNewsletterMessage,
  getBinaryNodeChild,
  getContentType,
  getAggregateVotesInPollMessage,
  getDevice,
  getUrlInfo,
  GroupMetadata,
  GroupParticipant,
  isJidGroup,
  isJidNewsletter,
  isLidUser,
  jidNormalizedUser,
  makeCacheableSignalKeyStore,
  MessageUpsertType,
  ParticipantAction,
  prepareWAMessageMedia,
  proto,
  useMultiFileAuthState,
  UserFacingSocketConfig,
  USyncQuery,
  USyncUser,
  WABrowserDescription,
  WACallEvent,
  WAConnectionState,
  WAMediaUpload,
  WAMessage,
  WAMessageUpdate,
  WASocket,
  WAUrlInfo,
} from '@whiskeysockets/baileys';
import {
  ConfigService,
  ConfigSessionPhone,
  Database,
  GlobalWebhook,
  QrCode,
  ProviderSession,
  EnvProxy,
  LogLevel,
} from '../../config/env.config';
import { Logger } from '../../config/logger.config';
import { INSTANCE_DIR, ROOT_DIR } from '../../config/path.config';
import { join, normalize } from 'path';
import axios, { AxiosError } from 'axios';
import { Agent as HttpAgent } from 'http';
import { Agent as HttpsAgent } from 'https';
import qrcode, { QRCodeToDataURLOptions } from 'qrcode';
import qrcodeTerminal from 'qrcode-terminal';
import { Boom } from '@hapi/boom';
import EventEmitter2 from 'eventemitter2';
import { release, tmpdir } from 'os';
import P from 'pino';
import {
  AudioMessageFileDto,
  ContactMessage,
  MediaFileDto,
  MediaMessage,
  Options,
  SendAudioDto,
  SendContactDto,
  SendEventDto,
  SendLinkDto,
  SendLocationDto,
  SendMediaDto,
  SendStatusDto,
  SendPollDto,
  SendQuizDto,
  SendReactionDto,
  SendStickerDto,
  SendTextDto,
} from '../dto/sendMessage.dto';
import { isArray, isBase64, isNotEmpty, isURL } from 'class-validator';
import {
  ArchiveChatDto,
  ContactActivityDto,
  DeleteMessage,
  EditEvent,
  EditMessage,
  PinMessage,
  PollVote,
  ForwardMessage,
  OnWhatsAppDto,
  ReadMessageDto,
  ReadMessageIdDto,
  RejectCallDto,
  FetchHistoryDto,
  UpdatePresenceDto,
  WhatsAppNumberDto,
} from '../dto/chat.dto';
import {
  BadRequestException,
  InternalServerErrorException,
  NotFoundException,
} from '../../exceptions';
import {
  CreateGroupDto,
  GroupJid,
  GroupPictureDto,
  GroupUpdateParticipantDto,
} from '../dto/group.dto';
import NodeCache from 'node-cache';
import {
  AuthState,
  AuthStateProvider,
} from '../../utils/use-multi-file-auth-state-provider-files';
import mime from 'mime-types';
import { Instance, Webhook } from '@prisma/client';
import { WebhookEvents, WebhookEventsEnum, WebhookEventsType } from '../dto/webhook.dto';
import { Query, Repository } from '../../repository/repository.service';
import PrismType from '@prisma/client';
import * as s3Service from '../../integrations/minio/minio.utils';
import { ProviderFiles } from '../../provider/sessions';
import { Websocket } from '../../websocket/server';
import { ulid } from 'ulid';
import { isValidUlid } from '../../validate/ulid';
import sharp from 'sharp';
import { voiceWaveform } from '../../utils/audio-waveform';
import ffmpeg from 'fluent-ffmpeg';
import { PassThrough } from 'stream';
import {
  accessSync,
  constants,
  existsSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'fs';
import { randomBytes, createHash } from 'crypto';
import { useDatabaseAuthState } from '../../utils/use-database-auth-state';
import { createProxyAgents } from '../../utils/proxy';
import { fetchLatestBaileysVersionV2 } from '../../utils/wa-version';
import { getJidUser, getUserGroup } from '../../utils/extract-id';
import {
  contactActivity,
  findKnownContacts,
  historyCoverage,
  ownerNumberOf,
} from '../../utils/contact-activity';
import {
  encryptPollVote,
  isPollType,
  POLL_ADDRESSING_KEY,
  POLL_SECRET_KEY,
  PollAddressing,
  pollSecretOf,
  readPollVote,
  withoutPollSecret,
} from '../../utils/poll-vote';
import {
  encryptEventEdit,
  eventFields,
  isEventType,
  readEventEdit,
} from '../../utils/event-edit';
import {
  EDITED_AT_KEY,
  EDITED_FIELD,
  editedAtOf,
  editedTextOf,
  isProtocolEdit,
  isSecretMessageEdit,
  messageSecretOf,
  readMessageEdit,
} from '../../utils/message-edit';
import { getObjectUrl } from '../../integrations/minio/minio.utils';
import { encodeProps } from '../../utils/encode.props';
import { voipSupervisor } from '../../voip/voip.supervisor';
import { backoffDelay } from '../../utils/reconnect-backoff';
import { connectLimiter, Semaphore } from '../../utils/connect-limiter';
import { yieldToLoop } from '../../utils/yield-to-loop';
import { socketLease } from '../../utils/socket-lease';
import { PresenceWatcher, PresenceSnapshot } from './presence.service';
// Not re-exported from the package root, but the package publishes no `exports`
// map so the subpath is importable. Using Baileys' own helpers keeps the stored
// token in exactly the shape presenceSubscribe later reads back.
import {
  isTcTokenExpired,
  resolveIssuanceJid,
  resolveTcTokenJid,
  storeTcTokensFromIqResult,
} from '@whiskeysockets/baileys/lib/Utils/tc-token-utils.js';

// After creds are lost, a paired instance can only recover by a human scanning a
// fresh QR. Building a socket per backend connect-poll just churns WASM signal
// repos (the RAM leak). We allow a short burst of RESCAN_MAX_ATTEMPTS rebuilds so
// a user who fumbles the scan can retry immediately, then throttle with a cooldown
// (after which a fresh burst is allowed) so background polling stops churning.
// Un-enriched channels resolved per fetchChannels call. Small enough that the batch is
// never a burst WhatsApp throttles and never makes this hot path slow; repeated calls
// converge, since a resolved channel costs nothing on the next one.
const FETCH_CHANNELS_MAX_LOOKUPS = 5;

// Matches prewarmChannels' PER_CALL_DELAY_MS — both walk a channel list issuing one
// live WhatsApp lookup per entry, so they have to be equally polite to the socket.
const ADD_CHANNEL_PER_CALL_DELAY_MS = 150;

// Webhook delivery must never be able to wedge this process. axios defaults to no
// timeout at all, and several Baileys handlers below `await` the post — so a consumer
// that accepts the connection but never answers leaves the request pending forever,
// pinning a socket and retaining its payload. The pool bounds a burst: past
// maxSockets, further posts queue inside the agent instead of opening new
// connections, and keepAlive avoids a TCP+TLS handshake per post when the whole fleet
// reconnects at once.
const parsedWebhookTimeout = Number.parseInt(process.env.WEBHOOK_TIMEOUT_MS ?? '', 10);
const WEBHOOK_TIMEOUT_MS =
  Number.isFinite(parsedWebhookTimeout) && parsedWebhookTimeout > 0 ? parsedWebhookTimeout : 10_000;

// The pool is process-wide, shared by every instance on this node — so it is not just a
// per-instance burst bound, it is the point where one slow backend stalls the whole fleet.
// At 32, a backend answering in ~1s lets ~32 posts/s through for *all* instances combined;
// once 32 are in flight every other instance's webhooks queue behind them, sockets drop,
// and the reconnects feed still more connectionUpdate posts into the same jam. Size it for
// the fleet (roughly instances x expected posts/s x latency), not for one instance.
const parsedWebhookMaxSockets = Number.parseInt(process.env.WEBHOOK_MAX_SOCKETS ?? '', 10);
const WEBHOOK_MAX_SOCKETS =
  Number.isFinite(parsedWebhookMaxSockets) && parsedWebhookMaxSockets > 0
    ? parsedWebhookMaxSockets
    : 256;

const webhookHttpAgent = new HttpAgent({ keepAlive: true, maxSockets: WEBHOOK_MAX_SOCKETS });
const webhookHttpsAgent = new HttpsAgent({ keepAlive: true, maxSockets: WEBHOOK_MAX_SOCKETS });

const WEBHOOK_POST_CONFIG = {
  timeout: WEBHOOK_TIMEOUT_MS,
  httpAgent: webhookHttpAgent,
  httpsAgent: webhookHttpsAgent,
  maxContentLength: 64 * 1024,
  maxRedirects: 0,
} as const;

// The largest accounts sit in 1,000+ groups with 80k+ participants. Passes over their group
// payloads yield to the event loop at these intervals, so one account's groups cannot stall
// every other request for seconds. What the passes produce is unchanged.
const GROUP_YIELD_EVERY_GROUPS = 50;
const GROUP_YIELD_EVERY_PARTICIPANTS = 5000;
// Must equal BULK_ROSTER_SYNC_GROUPS in wa-send-later-be src/common/utils/groupWebhookPayload.ts.
const BULK_ROSTER_SYNC_GROUPS = 25;
const parsedGroupFetchConcurrency = Number.parseInt(process.env.GROUP_FETCH_CONCURRENCY ?? '', 10);
// Process-wide cap on accounts building a full group list at once (see fetchAllGroups).
const groupFetchLimiter = new Semaphore(
  Number.isFinite(parsedGroupFetchConcurrency) && parsedGroupFetchConcurrency > 0
    ? parsedGroupFetchConcurrency
    : 2,
);

/**
 * A plain-JSON copy of a Baileys object, for a Prisma Json column.
 *
 * Baileys hands over protobuf-decoded objects: 64-bit fields are long.js `Long` instances whose
 * methods (toInt, toNumber, ...) are enumerable on the prototype, and Prisma's Json validation walks
 * them with for..in and rejects the whole write — "Invalid value for argument `toInt`: We could not
 * serialize [object Function] value". Every chat and message in a history sync carries such a
 * timestamp, so none of them were ever stored. messages.upsert has always saved through this same
 * round-trip; this gives the other writes the identical stored shape (a Long becomes
 * {low, high, unsigned}, a Buffer {type, data}), which is also exactly what the webhooks already
 * put on the wire when they serialise the same objects.
 */
/** An on-demand history anchor's time in seconds, whether given in seconds or milliseconds. */
const historySeconds = (t?: number) => {
  const v = t ?? Date.now();
  return v > 1e12 ? Math.floor(v / 1000) : v;
};

const toJsonValue = (value: unknown): PrismType.Prisma.JsonValue =>
  value === undefined ? null : JSON.parse(JSON.stringify(value));

const parsedRescanCooldown = Number.parseInt(process.env.RESCAN_COOLDOWN_MS ?? '', 10);
const RESCAN_COOLDOWN_MS =
  Number.isFinite(parsedRescanCooldown) && parsedRescanCooldown > 0
    ? parsedRescanCooldown
    : 5 * 60 * 1000;

const parsedRescanMax = Number.parseInt(process.env.RESCAN_MAX_ATTEMPTS ?? '', 10);
const RESCAN_MAX_ATTEMPTS =
  Number.isFinite(parsedRescanMax) && parsedRescanMax > 0 ? parsedRescanMax : 5;

// A paired instance WITH creds.me but whose device was removed on the phone keeps
// attempting a login WhatsApp rejects with 428 (credsLost never fires because me is
// present) — it flaps and fires a "connectionUpdated" webhook every ~60s. We keep
// reconnecting (a real network outage self-heals the same way), but after this many
// consecutive failed reconnects we stop firing the close webhook so it goes quiet in
// the drain instead of storming it. Recovery ('open') still fires and resets the count.
const parsedQuiet = Number.parseInt(process.env.MAX_RECONNECT_BEFORE_QUIET ?? '', 10);
const MAX_RECONNECT_BEFORE_QUIET =
  Number.isFinite(parsedQuiet) && parsedQuiet > 0 ? parsedQuiet : 3;

// How long a socket must stay open before we treat the connection as recovered and
// clear the backoff. Reaching 'open' is NOT recovery on its own: a stream:error
// conflict/replaced flap reaches 'open' on every cycle, so resetting there pins
// reconnectAttempts at 1 - backoffDelay never leaves its base and
// MAX_RECONNECT_BEFORE_QUIET can never be reached. Only a connection that HOLDS is
// evidence the cause is gone.
const parsedStable = Number.parseInt(process.env.STABLE_CONNECTION_MS ?? '', 10);
const STABLE_CONNECTION_MS =
  Number.isFinite(parsedStable) && parsedStable > 0 ? parsedStable : 60_000;

// After a QR scan WhatsApp always ends the stream with 515 restartRequired, and the new
// credentials only work on a fresh socket. That restart is part of pairing, not a failure,
// so it reconnects immediately instead of through the jittered backoff (which cost every
// scan 2-4s). A 515 repeating inside this window is treated as a real fault and falls back
// to the normal backoff, so a server that keeps answering 515 cannot drive a tight loop.
const parsedRestartWindow = Number.parseInt(process.env.RESTART_REQUIRED_FAST_WINDOW_MS ?? '', 10);
const RESTART_REQUIRED_FAST_WINDOW_MS =
  Number.isFinite(parsedRestartWindow) && parsedRestartWindow > 0 ? parsedRestartWindow : 30_000;

// A reconnect reloads credentials from Postgres, so it must not start while a save of new
// credentials is still in flight — after a QR scan that save carries the pairing itself, and a
// socket built from the previous, unpaired copy fails the link. Reconnects wait for pending saves,
// but never longer than this: a database that hangs must not strand the instance offline.
const parsedCredsSaveWait = Number.parseInt(process.env.CREDS_SAVE_WAIT_MS ?? '', 10);
const CREDS_SAVE_WAIT_MS =
  Number.isFinite(parsedCredsSaveWait) && parsedCredsSaveWait > 0 ? parsedCredsSaveWait : 10_000;

// Media downloads used to be a single axios.get with no timeout and no retry, so
// one dropped socket permanently failed the message (and refunded the user's
// credit). Node >= 19 defaults http(s).globalAgent to keepAlive:true: a socket
// the object store or its proxy reaped while it sat idle in the pool gets picked
// for the next download and dies with ECONNRESET before any response arrives —
// intermittently, per-message, with no HTTP status to explain it. Dedicated
// non-pooling agents remove the stale-socket race entirely; the retry covers the
// rest (transient resets, 5xx, rate limits). Worst case with the defaults below
// (3 attempts + backoff) stays well under the 120s the backend waits.
const mediaHttpAgent = new HttpAgent({ keepAlive: false });
const mediaHttpsAgent = new HttpsAgent({ keepAlive: false });

const parsedMediaTimeout = Number.parseInt(
  process.env.MEDIA_DOWNLOAD_TIMEOUT_MS ?? '',
  10,
);
const MEDIA_DOWNLOAD_TIMEOUT_MS =
  Number.isFinite(parsedMediaTimeout) && parsedMediaTimeout > 0
    ? parsedMediaTimeout
    : 25 * 1000;

const parsedMediaRetries = Number.parseInt(process.env.MEDIA_DOWNLOAD_RETRIES ?? '', 10);
const MEDIA_DOWNLOAD_RETRIES =
  Number.isFinite(parsedMediaRetries) && parsedMediaRetries > 0 ? parsedMediaRetries : 3;

export const MessageSubtype = () => [
  'ephemeralMessage',
  'documentWithCaptionMessage',
  'viewOnceMessage',
  'viewOnceMessageV2',
  // WhatsApp's own animated stickers: { lottieStickerMessage: { message: { stickerMessage } } }
  'lottieStickerMessage',
];

export const TypeMediaMessage = () => [
  'imageMessage',
  'documentMessage',
  'audioMessage',
  'videoMessage',
  'stickerMessage',
  'ptvMessage',
];

type InstanceQrCode = {
  count: number;
  paringCode?: string;
  code?: string;
  base64?: string;
};

type InstanceStateConnection = {
  state: 'refused' | WAConnectionState;
  statusReason?: number;
  // Raw attributes of the WhatsApp <failure> / <stream:error> node that closed the
  // socket, e.g. { reason: '401', location: 'frc' }. Baileys stashes these in Boom.data
  // but statusReason alone throws them away — and the numeric code cannot distinguish a
  // user unlinking the device from WhatsApp revoking a restricted account: both are 401.
  failureNode?: { tag?: string; attrs?: Record<string, string> };
  failureMessage?: string;
  // Paired instance whose creds are gone — only a fresh QR scan can recover it.
  // Surfaced on the status response/webhook so the product can prompt a re-scan,
  // and used to gate doomed socket rebuilds (see isAwaitingRescan).
  requiresRescan?: boolean;
};

/**
 * Pulls the WhatsApp failure node out of the Boom that Baileys ended the socket with.
 * Exactly three Baileys paths attach `data` to the Boom (baileys 7.0.0-rc13, Socket/socket.js):
 *   - `CB:failure`      (:797) → data is the node's attrs, e.g. { reason: '401', location: 'frc' }
 *   - `CB:stream:error` (:792) → data is the whole BinaryNode, { tag, attrs, content }
 *   - `mapWebSocketError` (:964) → data is a raw Node Error (ECONNRESET etc.) — NOT a WhatsApp
 *     verdict, just a dropped socket. Its enumerable code/errno/syscall would otherwise be
 *     reported as failure attrs, which is the exact confusion this field exists to remove.
 *     It is rejected here; `failureMessage` still carries "WebSocket Error (...)".
 * Normalise the first two to { tag, attrs }, keeping only primitive attr values so the result
 * is safe to JSON-serialise onto the webhook (BinaryNodes carry Buffer content).
 */
const extractFailureNode = (
  error?: Error,
): InstanceStateConnection['failureNode'] => {
  const data = (error as Boom)?.data;
  if (!data || typeof data !== 'object' || data instanceof Error) {
    return undefined;
  }

  const node = 'attrs' in data ? (data as Record<string, any>) : { attrs: data };
  const attrs: Record<string, string> = {};
  for (const [key, value] of Object.entries(node.attrs ?? {})) {
    if (typeof value === 'string' || typeof value === 'number') {
      attrs[key] = String(value);
    }
  }

  const tag = typeof node.tag === 'string' ? node.tag : undefined;
  if (!tag && Object.keys(attrs).length === 0) {
    return undefined;
  }

  return { tag, attrs };
};

/**
 * True when the buffer is an HEVC-coded HEIF still (an iPhone .heic).
 *
 * sharp's prebuilt libvips compiles libheif AVIF-only — no HEVC decoder, for patent
 * reasons — so these blow up in the thumbnail step with an opaque
 * "source: bad seek to N / Support for this compression format has not been built in"
 * dump that the caller surfaces verbatim as a PROVIDER 500. WhatsApp cannot render
 * HEIC either, so the file is undeliverable rather than merely un-thumbnailable, and
 * it is worth naming that plainly before the media is uploaded to the CDN.
 *
 * Detection reads the ISO-BMFF ftyp brand rather than the declared mimetype, which is
 * routinely `application/octet-stream` for .heic. AVIF shares the container but decodes
 * fine, so its brands are excluded.
 */
const isHeicBuffer = (buffer?: Buffer): boolean => {
  if (!Buffer.isBuffer(buffer) || buffer.length < 12) {
    return false;
  }
  if (buffer.toString('ascii', 4, 8) !== 'ftyp') {
    return false;
  }

  const avifBrands = new Set(['avif', 'avis', 'av01']);
  const heicBrands = new Set([
    'heic', 'heix', 'heim', 'heis', 'hevc', 'hevx', 'hevm', 'hevs', 'mif1', 'msf1',
  ]);

  // Compatible brands follow the 4-byte minor version at offset 16; an AVIF may declare
  // the generic `mif1` HEIF brand as its major, so the whole list is scanned first.
  const boxSize = buffer.readUInt32BE(0);
  const end = Math.min(boxSize > 0 ? boxSize : buffer.length, buffer.length);
  for (let offset = 16; offset + 4 <= end; offset += 4) {
    if (avifBrands.has(buffer.toString('ascii', offset, offset + 4).toLowerCase())) {
      return false;
    }
  }

  const majorBrand = buffer.toString('ascii', 8, 12).toLowerCase();
  return !avifBrands.has(majorBrand) && heicBrands.has(majorBrand);
};

/** Media may be a URL string or raw bytes; only the former belongs in an error message. */
const mediaLabel = (fileName?: string, media?: unknown): string =>
  fileName || (typeof media === 'string' ? media : 'attached image');

const HEIC_UNSUPPORTED_MESSAGE =
  'Unsupported image format: HEIC/HEIF. WhatsApp cannot render it and this server cannot ' +
  'decode it (sharp ships an AVIF-only libheif). Convert the image to JPEG before sending';

/** Group notices kept as messages (see withGroupNotice); the rest (call logs, security codes…) aren't. */
const GROUP_NOTICES = new Set([
  'GROUP_CREATE',
  'GROUP_CHANGE_SUBJECT',
  'GROUP_CHANGE_DESCRIPTION',
  'GROUP_CHANGE_ICON',
  'GROUP_CHANGE_ANNOUNCE',
  'GROUP_CHANGE_RESTRICT',
  'GROUP_PARTICIPANT_ADD',
  'GROUP_PARTICIPANT_REMOVE',
  'GROUP_PARTICIPANT_LEAVE',
  'GROUP_PARTICIPANT_PROMOTE',
  'GROUP_PARTICIPANT_DEMOTE',
  'GROUP_PARTICIPANT_INVITE',
  'GROUP_PARTICIPANT_ACCEPT',
  'GROUP_PARTICIPANT_ADD_REQUEST_JOIN',
  'GROUP_PARTICIPANT_CHANGE_NUMBER',
]);


/**
 * The first link in a message, as WhatsApp's own app finds one: with a scheme ("https://…"), or
 * written bare ("bolna.ai/symphony", "www.site.com"), which people paste all the time. Not an
 * email address, and not "2.5" or "v1.2". Trailing punctuation is left out. A bare link is
 * returned as written: the preview fetches it over https, and its matched text has to be exactly
 * what's in the message for WhatsApp to show the card.
 */
export function firstLinkIn(text: string | undefined): string | undefined {
  if (!text) return undefined;
  const pattern =
    /(?:https?:\/\/[^\s<>"']+|(?<![@\w.\/-])(?:www\.)?(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,24}(?::\d{2,5})?(?:[/?#][^\s<>"']*)?)/gi;
  for (const match of text.matchAll(pattern)) {
    const link = match[0].replace(/[).,!?:;'"]+$/, '');
    if (/^https?:\/\//i.test(link)) return link;
    // Bare: the name must end in a real-looking top-level domain, not "file.txt" or "etc.etc".
    const host = link.replace(/[/?#:].*$/, '').toLowerCase();
    const tld = host.slice(host.lastIndexOf('.') + 1);
    if (BARE_LINK_TLDS.has(tld)) return link;
  }
  return undefined;
}

/** Top-level domains a link written without "https://" is recognised by (the common ones). */
const BARE_LINK_TLDS = new Set([
  'com', 'org', 'net', 'edu', 'gov', 'io', 'ai', 'co', 'in', 'me', 'app', 'dev', 'xyz', 'info', 'biz',
  'uk', 'us', 'ca', 'au', 'nz', 'de', 'fr', 'es', 'it', 'nl', 'se', 'no', 'dk', 'fi', 'ie', 'ch', 'at',
  'be', 'pt', 'pl', 'br', 'mx', 'ar', 'cl', 'za', 'ng', 'ke', 'ae', 'sa', 'qa', 'sg', 'my', 'id', 'ph',
  'th', 'vn', 'jp', 'kr', 'cn', 'hk', 'tw', 'pk', 'bd', 'lk', 'np', 'tv', 'fm', 'gg', 'ly', 'to', 'link',
  'site', 'online', 'store', 'shop', 'tech', 'live', 'blog', 'news', 'club', 'events', 'page', 'so', 'sh',
]);

/**
 * In an animated WebP (RIFF "WEBP": VP8X, ANIM, then one ANMF chunk per frame), the number of
 * bytes from the start of the file to the end of the first ANMF chunk: what WhatsApp calls a
 * sticker's firstFrameLength. undefined when the file isn't laid out that way.
 */
export function webpFirstFrameLength(webp: Buffer): number | undefined {
  if (webp.length < 12 || webp.toString('ascii', 0, 4) !== 'RIFF' || webp.toString('ascii', 8, 12) !== 'WEBP') {
    return undefined;
  }
  let offset = 12;
  while (offset + 8 <= webp.length) {
    const fourcc = webp.toString('ascii', offset, offset + 4);
    const size = webp.readUInt32LE(offset + 4);
    const end = offset + 8 + size + (size % 2); // chunks are padded to an even length
    if (fourcc === 'ANMF') return Math.min(end, webp.length);
    offset = end;
  }
  return undefined;
}

export class WAStartupService {
  constructor(
    private readonly configService: ConfigService,
    private readonly eventEmitter: EventEmitter2,
    private readonly repository: Repository,
    private readonly providerFiles: ProviderFiles,
    private readonly ws: Websocket,
  ) {
    this.authStateProvider = new AuthStateProvider(
      this.configService,
      this.providerFiles,
    );
  }

  private logger = new Logger(this.configService, 'wa-startup-service');
  /** Ack top-level <status> stanzas on this instance's sockets (shouldAckStatus; utils/status-ack.ts). */
  private ackStatusEnabled = false;
  private readonly instance: Partial<Instance> = {};
  private readonly webhook: Partial<Webhook> & { events?: WebhookEvents } = {};
  private readonly msgRetryCounterCache: CacheStore = new NodeCache({ stdTTL: 3600, maxKeys: 10000 });
  private readonly userDevicesCache: CacheStore = new NodeCache({ stdTTL: 1800, maxKeys: 50000 });
  /**
   * Recipient existence lookups are USync round-trips, and nothing cached them:
   * every send to the same recipient paid for one again. Only positive results
   * are cached — a number absent from WhatsApp today may join tomorrow, and that
   * is the answer that rejects sends, so it must not be held.
   */
  private readonly numberLookupCache = new NodeCache({ stdTTL: 6 * 3600, maxKeys: 50000 });
  private readonly instanceQr: InstanceQrCode = { count: 0 };
  private readonly stateConnection: InstanceStateConnection = { state: 'close' };
  private readonly databaseOptions: Database =
    this.configService.get<Database>('DATABASE');

  /**
   * Presence cache + online-trigger watches. Owns its own subscribe throttling
   * and re-subscribes on every `open` (subscriptions are socket-scoped).
   */
  private readonly presenceWatcher = new PresenceWatcher({
    subscribe: async (jid) => {
      if (!this.client) {
        throw new Error('socket not connected');
      }
      // A subscribe without a trusted-contact token is accepted and silently
      // ignored, so make sure we hold one first. No-op once issued.
      await this.ensureTrustToken(jid);
      return this.client.presenceSubscribe(jid);
    },
    announceAvailable: () => {
      if (!this.client) {
        return Promise.reject(new Error('socket not connected'));
      }
      return this.client.sendPresenceUpdate('available');
    },
    onOnline: (watches, snapshot) => {
      for (const watch of watches) {
        const payload = {
          watchId: watch.watchId,
          number: watch.number,
          jid: watch.jid,
          onlineAt: Math.floor(snapshot.updatedAt / 1000),
          lastKnownPresence: snapshot.lastKnownPresence,
          lastSeen: snapshot.lastSeen,
          // Which channel carried the signal. A fire off group chat-state is a
          // materially different event from a direct one — it means the contact
          // typed somewhere shared rather than simply opening WhatsApp — and
          // without this the distinction is unrecoverable after the fact.
          source: snapshot.source,
          viaJid: snapshot.viaJid ?? null,
        };
        this.logger.info(
          `presence watch fired for ${watch.jid} (${watch.watchId}) via ${snapshot.source}`,
        );
        this.ws.send(this.instance.name, 'presence.online', payload);
        this.sendDataWebhook('presenceOnline', payload);
      }
    },
    onExpire: (watches) => {
      for (const watch of watches) {
        const snapshot = this.presenceWatcher.getSnapshot(watch.jid);
        const payload = {
          watchId: watch.watchId,
          number: watch.number,
          jid: watch.jid,
          expiredAt: Math.floor(Date.now() / 1000),
          lastKnownPresence: snapshot?.lastKnownPresence ?? null,
          lastSeen: snapshot?.lastSeen ?? null,
        };
        this.logger.info(`presence watch expired for ${watch.jid} (${watch.watchId})`);
        this.ws.send(this.instance.name, 'presence.watch.expired', payload);
        this.sendDataWebhook('presenceWatchExpired', payload);
      }
    },
    // Retried on the refresh cycle for watches whose LID lookup failed at
    // registration — see PresenceWatcherDeps.expandJids.
    expandJids: (number) => this.presenceJids(number),
    logger: {
      info: (msg) => this.logger.info(msg),
      warn: (msg) => this.logger.warn(msg),
      error: (msg) => this.logger.error(msg),
    },
  });

  private endSession = false;
  public client: WASocket;
  private authState: Partial<AuthState> = {};
  private authStateProvider: AuthStateProvider;
  private phoneNumber: string;
  private reconnecting = false;
  // When the last immediate restart-required reconnect ran; see RESTART_REQUIRED_FAST_WINDOW_MS.
  private lastRestartReconnectAt = 0;
  // Credential saves still writing to Postgres; see CREDS_SAVE_WAIT_MS.
  private readonly credsSaves = new Set<Promise<void>>();
  // Timestamps of the connect attempt in progress, logged when it reaches 'open'.
  private connectTiming?: { startedAt: number; authMs?: number; socketMs?: number };
  private reconnectAttempts = 0;
  private reconnectTimer?: ReturnType<typeof setTimeout>;
  private stableTimer?: ReturnType<typeof setTimeout>;
  private prewarmActive = false;
  private rescanFlaggedAt = 0;
  private rescanAttempts = 0;

  /**
   * Continuous, self-healing reconnect — the primary keep-alive (event-driven,
   * no fixed interval). On a recoverable close we schedule one attempt with
   * jittered backoff; if that attempt *throws* before a live socket can take
   * over the retry loop (e.g. a transient DB/network error inside setSocket),
   * we reschedule ourselves, so a paired instance is never left permanently
   * closed with no pending retry. The timer handle is stored so a removed
   * instance can cancel it (stopReconnect) instead of resurrecting itself.
   */
  private scheduleReconnect(opts: { immediate?: boolean } = {}) {
    if (this.reconnecting) return;
    this.reconnecting = true;
    // Jittered exponential backoff de-synchronizes instances that all dropped
    // together, so retries don't hammer WhatsApp in lockstep waves (the lockstep
    // is what earns repeated 428 connectionClosed).
    // An immediate reconnect is not a failed attempt, so it neither waits nor grows the backoff.
    const delay = opts.immediate ? 0 : backoffDelay(this.reconnectAttempts);
    if (!opts.immediate) this.reconnectAttempts++;
    this.logger.info(
      opts.immediate
        ? 'reconnecting immediately after restart-required (515)'
        : `reconnect scheduled in ${delay}ms (attempt ${this.reconnectAttempts})`,
    );
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.reconnectTimer = setTimeout(async () => {
      this.reconnectTimer = undefined;

      // A live socket may have taken over while this timer was pending, and reconnecting
      // on top of it is actively harmful: connectToWhatsapp only short-circuits on
      // 'connecting', so an 'open' instance falls through to teardown-and-rebuild. The
      // replacement lands on the same creds before the old socket's close reaches
      // WhatsApp, which answers 440 conflict/replaced — killing a healthy connection and
      // scheduling yet another reconnect. That is a self-sustaining flap, and the only
      // thing it needs to start is one stale timer outliving the drop that armed it.
      //
      // stopReconnect() on 'open' normally cancels this, so reaching here while open means
      // the close that scheduled it was processed *after* the replacement opened — the
      // exact ordering a conflict/replaced produces, since the new socket must connect
      // before WhatsApp terminates the old one.
      if (this.stateConnection.state === 'open') {
        this.logger.info('reconnect skipped - instance is already open');
        this.reconnecting = false;
        return;
      }

      // The socket about to be built loads credentials from Postgres; do not let it read them
      // while newer ones are still being written. See CREDS_SAVE_WAIT_MS.
      await this.waitForPendingCredsSaves();
      // Re-read: the state can change while waiting, which the narrowing above cannot see.
      const stateAfterWait: string = this.stateConnection.state;
      if (stateAfterWait === 'open') {
        this.logger.info('reconnect skipped - instance is already open');
        this.reconnecting = false;
        return;
      }

      try {
        await this.connectToWhatsapp();
        // Success: a live socket now owns the loop — its connection.update
        // drives the next step ('open' resets attempts, 'close' calls us again).
        this.reconnecting = false;
      } catch (err) {
        // connectToWhatsapp threw before a socket could take over, so nothing
        // else will reschedule — keep the loop alive here.
        this.reconnecting = false;
        this.logger.error('reconnect attempt failed - will retry', err);
        this.scheduleReconnect();
      }
    }, delay);
  }

  /** Start persisting the current credentials and remember the save until it settles. */
  private trackCredsSave(): Promise<void> {
    const save = this.authState.saveCreds();
    this.credsSaves.add(save);
    const settle = () => this.credsSaves.delete(save);
    save.then(settle, settle);
    return save;
  }

  /** Resolve once every in-flight credentials save has settled, or after CREDS_SAVE_WAIT_MS. */
  private async waitForPendingCredsSaves(): Promise<void> {
    if (this.credsSaves.size === 0) return;
    const startedAt = Date.now();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timedOut = await Promise.race([
      Promise.allSettled([...this.credsSaves]).then(() => false),
      new Promise<boolean>((resolve) => {
        timer = setTimeout(() => resolve(true), CREDS_SAVE_WAIT_MS);
      }),
    ]);
    clearTimeout(timer);
    if (timedOut) {
      this.logger.warn(
        `credentials save still pending after ${CREDS_SAVE_WAIT_MS}ms - reconnecting anyway`,
      );
    } else {
      this.logger.info(`waited ${Date.now() - startedAt}ms for credentials save before reconnecting`);
    }
  }

  /** Cancel any pending reconnect (instance removed / recovered / shutdown). */
  public stopReconnect() {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = undefined;
    }
    // Cleared here too so teardown (clearListeners -> stopReconnect) cannot leave a
    // timer holding this service alive. The 'open' path arms it *after* calling this.
    if (this.stableTimer) {
      clearTimeout(this.stableTimer);
      this.stableTimer = undefined;
    }
    this.reconnecting = false;
  }

  /**
   * Log the instance out and wipe its session.
   *
   * Baileys' logout() first tells WhatsApp to remove this companion device, and that send
   * throws "Connection Closed" whenever the socket is not open — an instance parked on a
   * 403, waiting out a reconnect backoff, or mid-handshake. Its end() is then a no-op on an
   * already-closed socket, so no close event would ever arrive either: /instance/logout
   * answered 500 and the session stayed, including the backend's own logout of banned
   * accounts. With no socket to send on, run the same 401 close a completed logout
   * produces, so the webhooks, backend logout and session wipe all still happen.
   * WhatsApp is not told in that case; the phone keeps listing the device until it expires.
   */
  public async logout(reason: string) {
    if (this.client?.ws?.isOpen) {
      await this.client.logout(reason);
      return;
    }
    this.logger.warn(
      `logout requested while the socket is not open (state: ${this.stateConnection.state}) - ` +
        'removing the session locally',
    );
    this.stopReconnect();
    await this.connectionUpdate({
      connection: 'close',
      lastDisconnect: {
        error: new Boom(reason, { statusCode: DisconnectReason.loggedOut }),
        date: new Date(),
      },
    });
  }

  /**
   * True when a creds-lost instance has used up its burst of RESCAN_MAX_ATTEMPTS
   * rebuilds and is still inside the cooldown. The connect controller checks this
   * to skip building another doomed socket (each build leaks a WASM signal repo)
   * on every backend connect-poll. The first RESCAN_MAX_ATTEMPTS attempts are let
   * through (so a user who fumbles the scan can retry); once the cooldown elapses,
   * a fresh burst is allowed again.
   */
  public isAwaitingRescan(): boolean {
    return (
      !!this.stateConnection.requiresRescan &&
      this.rescanAttempts >= RESCAN_MAX_ATTEMPTS &&
      Date.now() - this.rescanFlaggedAt < RESCAN_COOLDOWN_MS
    );
  }

  public async setPhoneNumber(v: string) {
    this.phoneNumber = v;
    try {
      if (this.configService.get<ProviderSession>('PROVIDER')?.ENABLED) {
        await this.providerFiles.removeSession(this.instance.name);
      } else {
        // Clear DB session so re-pairing starts a fresh login.
        // Guard against undefined id (Partial<Instance>) — an undefined filter would wipe all sessions.
        if (this.instance?.id) {
          await this.repository.session
            .deleteMany({ where: { instanceId: this.instance.id } })
            .catch((err) => this.logger.warn('session-cleanup-failed', err));
        }
        rmSync(join(INSTANCE_DIR, this.instance.name), { recursive: true, force: true });
      }
    } catch {
      //
    }
  }

  public async setInstanceName(name: string) {
    const i = await this.repository.instance.findUnique({
      where: { name },
    });

    Object.assign(this.instance, i);
    this.sendDataWebhook('statusInstance', {
      instance: this.instance.name,
      status: 'loaded',
    });

    this.logger = this.logger.setCtx(`${i.id}:${i.name}`);
  }

  public get instanceName() {
    return this.instance.name;
  }

  public get ownerJid() {
    return this.instance.ownerJid;
  }

  public get profilePictureUrl() {
    return this.instance.profilePicUrl;
  }

  public get qrCode(): Partial<InstanceQrCode> {
    return this.instanceQr;
  }

  public async loadWebhook() {
    const data = await this.repository.webhook.findFirst({
      where: { instanceId: this.instance.id },
    });
    if (!data) {
      return;
    }

    this.webhook.url = data?.url;
    this.webhook.enabled = data?.enabled;
    this.webhook.events = data?.events;
  }

  public async setWebhook(data: typeof this.webhook) {
    const find = await this.repository.webhook.findUnique({
      where: { instanceId: this.instance.id },
    });

    let update: typeof this.webhook;

    if (find) {
      update = await this.repository.updateWebhook(find.id, data);
    } else {
      update = await this.repository.webhook.create({
        data: {
          url: data.url,
          enabled: data.enabled,
          events: data?.events,
          instanceId: this.instance.id,
        },
        select: {
          id: true,
          url: true,
          enabled: true,
          events: true,
          instanceId: true,
        },
      });
    }
    Object.assign(this.webhook, update);

    return update;
  }

  public async findWebhook() {
    return await this.repository.webhook.findUnique({
      where: { instanceId: this.instance.id },
    });
  }

  /**
   * The instance as webhooks describe it, with the account's own LID added: receivers need it to
   * tell our own devices (on calls, or "message yourself") from the people we talk to.
   */
  private get webhookInstance() {
    return { ...this.instance, ownerLid: (this.client?.user as { lid?: string } | undefined)?.lid ?? null };
  }

  private async sendDataWebhook<T = any>(event: WebhookEventsType, data: T) {
    const eventDesc = WebhookEventsEnum[event];

    try {
      if (this.webhook?.enabled) {
        if (this.webhook?.events && this.webhook?.events[event]) {
          await axios.post(
            this.webhook.url,
            {
              event: eventDesc,
              instance: this.webhookInstance,
              data,
            },
            { headers: { 'Resource-Owner': this.instance.ownerJid }, ...WEBHOOK_POST_CONFIG },
          );
        }
        if (!this.webhook?.events) {
          await axios.post(
            this.webhook.url,
            {
              event: eventDesc,
              instance: this.webhookInstance,
              data,
            },
            { headers: { 'Resource-Owner': this.instance.ownerJid }, ...WEBHOOK_POST_CONFIG },
          );
        }
      }
    } catch (error) {
      const axiosError = error as AxiosError;
      this.logger.error('sendDataWebhook-local', {
        message: axiosError?.message,
        hostName: error?.hostname,
        code: axiosError?.code,
        headers: JSON.stringify(axiosError?.request?.headers || {}),
        data: JSON.stringify(axiosError?.response?.data || {}),
        stack: error?.stack,
        name: error?.name,
      });
    }

    try {
      const globalWebhook = this.configService.get<GlobalWebhook>('GLOBAL_WEBHOOK');
      if (globalWebhook?.ENABLED && isURL(globalWebhook.URL)) {
        await axios.post(
          globalWebhook.URL,
          {
            event: eventDesc,
            instance: this.webhookInstance,
            data,
          },
          { headers: { 'Resource-owner': this.instance.ownerJid }, ...WEBHOOK_POST_CONFIG },
        );
      }
    } catch (error) {
      const axiosError = error as AxiosError;
      this.logger.error('sendDataWebhook-global', {
        message: axiosError?.message,
        hostName: error?.hostname,
        code: axiosError?.code,
        headers: JSON.stringify(axiosError?.request?.headers || {}),
        data: JSON.stringify(axiosError?.response?.data || {}),
        stack: error?.stack,
        name: error?.name,
      });
    }

    data = undefined;
  }

  private async connectionUpdate({
    qr,
    connection,
    lastDisconnect,
  }: Partial<ConnectionState>) {
    if (qr) {
      if (this.qrCode.count === this.configService.get<QrCode>('QRCODE').LIMIT) {
        this.sendDataWebhook('qrcodeUpdated', {
          message: 'QR code limit reached, please login again',
          statusCode: DisconnectReason.badSession,
        });

        this.stateConnection.state = 'refused';
        this.stateConnection.statusReason = DisconnectReason.connectionClosed;
        // QR timeout is not a WhatsApp failure — don't let a previous close's node ride along.
        this.stateConnection.failureNode = undefined;
        this.stateConnection.failureMessage = undefined;

        this.sendDataWebhook('connectionUpdated', {
          instance: this.instance.name,
          ...this.stateConnection,
        });

        this.sendDataWebhook('statusInstance', {
          instance: this.instance.name,
          status: 'removed',
        });

        this.endSession = true;

        return this.eventEmitter.emit('no.connection', this.instance);
      }

      this.instanceQr.count++;

      const qrCodeOptions: QrCode = this.configService.get<QrCode>('QRCODE');
      const optsQrcode: QRCodeToDataURLOptions = {
        margin: 3,
        scale: 4,
        errorCorrectionLevel: 'H',
        color: { light: qrCodeOptions.LIGHT_COLOR, dark: qrCodeOptions.DARK_COLOR },
      };

      if (this.phoneNumber && !this.client?.authState?.creds?.registered) {
        this.instanceQr.paringCode = await this.client.requestPairingCode(
          this.phoneNumber,
        );
      }

      let toQrcode = qr;
      if (qr.startsWith('https://wa.me/settings/linked_devices#')) {
        const values = qr.split('#');
        toQrcode = values[1];
      }

      qrcode.toDataURL(toQrcode, optsQrcode, (error, base64) => {
        if (error) {
          this.logger.error('Qrcode generate failed:' + error.toString());
          return;
        }

        this.instanceQr.code = qr;
        this.instanceQr.base64 = base64;

        this.ws.send(this.instance.name, 'qrcode.updated', { ...this.instanceQr });

        this.sendDataWebhook('qrcodeUpdated', {
          qrcode: { instance: this.instance.name, ...this.instanceQr },
        });

        // Name included so a listener can tell whose QR this is: the emitter is global and
        // process-wide, so an unfiltered listener resolves on whichever instance emits first.
        this.eventEmitter.emit('qrcode.updated', {
          instance: this.instance.name,
          ...this.instanceQr,
        });
      });

      if (process.env.NODE_ENV === 'development') {
        qrcodeTerminal.generate(qr, { small: true }, (display) => {
          this.logger.info(`qrcode[${this.instanceName}]`, {
            count: this.instanceQr.count,
            paringCode: this.instanceQr?.paringCode,
          });
          console.log(display);
        });
      }
    }

    const closeError = lastDisconnect?.error as Boom;
    const closeStatusCode = closeError?.output?.statusCode;
    const failureNode = extractFailureNode(closeError);
    const failureMessage = closeError?.message;

    if (connection === 'close') {
      // The status code alone is ambiguous (401 = "user unlinked the device" AND
      // "WhatsApp revoked a restricted account"). The failure node's attrs are the
      // only thing that tells them apart, so always log them at close.
      this.logger.error(`connection closed[${this.instanceName}]`, {
        statusCode: closeStatusCode ?? 'none',
        failureNode: failureNode ?? 'none',
        message: failureMessage ?? 'none',
      });
    }

    // "Never paired" = no ownerJid AND Baileys creds not registered. Requiring
    // both avoids false-positives: a real session whose ownerJid is momentarily
    // null (loaded from DB, not yet 'open') still has registered creds, so it
    // is NOT treated as unpaired and will still reconnect.
    const neverPaired =
      !this.instance.ownerJid && !this.client?.authState?.creds?.registered;
    // Paired once (ownerJid survives) but the creds are gone — cleaningUp()
    // wipes Session rows on 401 without clearing ownerJid, so on the next boot
    // useDatabaseAuthState falls back to initAuthCreds() and the instance looks
    // paired while holding blank creds. Reconnecting can never authenticate;
    // only a fresh QR scan can. Without this the neverPaired guard misses it
    // (ownerJid is set) and it retries at the 60s cap forever.
    //
    // Identity is `creds.me`, NOT `creds.registered`: in Baileys 7.0.0-rc13
    // `registered` is only ever set true by the pairing-CODE flow
    // (messages-recv.js:940). QR pairing goes through
    // configureSuccessfulPairing, which sets `me`/`account` and leaves
    // `registered` false forever — so gating on `registered` would treat every
    // healthy QR-paired instance as dead and stop it reconnecting.
    const credsLost =
      !!this.instance.ownerJid &&
      !this.client?.authState?.creds?.me?.id &&
      !this.client?.authState?.creds?.registered;
    const isRestartRequired = closeStatusCode === DisconnectReason.restartRequired;
    // A never-authenticated socket closing (QR timeout etc.) is NOT a real
    // disconnect — suppress its webhook to kill the storm from connect-polling
    // unpaired instances. The post-scan restartRequired (515) is exempt: it's
    // part of normal pairing and must flow.
    //
    // Creds-lost: the FIRST close of an episode must flow — the backend
    // (wa-send-later-be) marks an instance OFFLINE + logs the user out ONLY from
    // this connectionUpdated(close) webhook (its status.instance handler ignores
    // `requiresRescan`), so suppressing it would leave the backend thinking a dead
    // instance is still ONLINE. Every *subsequent* close in the same episode is
    // pure noise: the backend already knows, and callers keep poking
    // /instance/connect regardless of connectionStatus, so each poke builds
    // another doomed socket and fires another identical webhook — that is the
    // "428 Reconnecting" storm. `requiresRescan` is only cleared by a successful
    // 'open', so this stays suppressed until the user actually re-scans.
    //
    // A paired instance that has been flapping (>= MAX_RECONNECT_BEFORE_QUIET
    // consecutive failed reconnects, never reaching 'open') does go quiet: the
    // backend already learned it's offline from the first few closes, it keeps
    // trying (so a network blip still self-heals and re-fires 'open'), and we stop
    // spamming a close webhook every cycle.
    const flappingQuiet =
      connection === 'close' &&
      !neverPaired &&
      !credsLost &&
      !isRestartRequired &&
      closeStatusCode !== DisconnectReason.loggedOut &&
      this.reconnectAttempts >= MAX_RECONNECT_BEFORE_QUIET;
    // "Already announced" MUST be derived from durable state, not memory.
    // INSTANCE_EXPIRATION_TIME defaults to 5 minutes, so delInstanceTime() drops
    // every non-open instance out of waInstances every 5 min; the next poke builds
    // a fresh WAStartupService whose in-memory requiresRescan/rescanAttempts are
    // back to zero. An in-memory marker therefore resets itself every 5 minutes and
    // the storm survives it. connectionStatus is persisted and setInstanceName()
    // reloads it, so it survives both eviction and a process restart: a creds-lost
    // instance already OFFLINE in the DB has had its one close webhook, and every
    // later close is storm noise.
    const credsLostRepeat = credsLost && this.instance.connectionStatus === 'OFFLINE';
    const suppressNoise =
      connection === 'close' &&
      (neverPaired || flappingQuiet || credsLostRepeat) &&
      !isRestartRequired;

    if (connection) {
      this.stateConnection.state = connection;
      this.stateConnection.statusReason = closeStatusCode ?? 200;
      // stateConnection is long-lived and spread into every webhook — clear the failure
      // detail on any non-close update, or a stale node rides along on the next 'open'.
      this.stateConnection.failureNode =
        connection === 'close' ? failureNode : undefined;
      this.stateConnection.failureMessage =
        connection === 'close' ? failureMessage : undefined;

      if (!suppressNoise) {
        const data = {
          instance: this.instance.name,
          ...this.stateConnection,
        };
        this.ws.send(this.instance.name, 'connection.update', data);
        this.sendDataWebhook('connectionUpdated', data);
      }
    }

    if (connection === 'close') {
      // Presence subscriptions live on the socket that just died. Watches are
      // kept (they are re-asserted on the next 'open'), the pending subscribe
      // queue is not.
      this.presenceWatcher.onConnectionClosed();
      // Canonical Baileys pattern: reconnect on everything except loggedOut (401).
      const isLoggedOut = closeStatusCode === DisconnectReason.loggedOut;
      // 403 is the other answer retrying cannot change — see the branch below.
      const isForbidden = closeStatusCode === DisconnectReason.forbidden;

      if (isLoggedOut) {
        // 401 — session is dead. Remove instance + delete session.
        this.sendDataWebhook('statusInstance', {
          instance: this.instance.name,
          status: 'removed',
        });
        this.eventEmitter.emit('remove.instance', this.instance, 'inner');
        this.client?.ws?.close();
        this.client?.end(new Error('Close connection'));
      } else if (isForbidden) {
        // 403 — WhatsApp is refusing this account outright (banned, blocked, or
        // otherwise barred). No amount of reconnecting changes that answer, but the
        // "reconnect on everything except 401" rule above sent it to scheduleReconnect
        // regardless, so a forbidden account rebuilt a socket on every backoff tick
        // forever. One was observed in production at **attempt 95**.
        //
        // The cost is not just wasted connects. Every rebuild constructs a WASM signal
        // repo whose memory the arena never returns to the OS, so a permanently-
        // forbidden instance leaks steadily for as long as the process lives — which is
        // a large part of why RSS climbs between restarts.
        //
        // Deliberately NOT deleting the session the way 401 does. A 401 is WhatsApp
        // saying this session is dead; a 403 is a judgement about the account, and it
        // can be lifted. Destroying the credentials would force a re-scan that may not
        // even be accepted, so the session is kept and the instance is simply parked.
        //
        // No extra webhook either: connectionUpdated already carries statusReason 403,
        // which is what drives the "Forbidden — account banned or blocked" alert.
        this.stopReconnect();
        this.logger.error(
          'connection forbidden (403) - not reconnecting; the account itself needs attention',
        );
        // Flip OFFLINE once, for the same reason the creds-lost branch does: the backend
        // only pokes instances the DB believes are ONLINE, so this stops it asking for a
        // socket that WhatsApp will refuse. Guarded so a repeat close cannot re-spam it.
        if (this.instance.connectionStatus !== 'OFFLINE') {
          this.instance.connectionStatus = 'OFFLINE';
          this.repository.instance
            .update({
              where: { id: this.instance.id },
              data: { connectionStatus: 'OFFLINE' },
            })
            .catch((err) =>
              this.logger.error('failed to mark forbidden instance OFFLINE', err),
            );
        }
      } else if (credsLost && !isRestartRequired) {
        // Unrecoverable without a human scanning a QR. Stop retrying and tell
        // the product so it can prompt a re-scan, instead of burning ~1
        // connection/minute per instance forever and earning 428s.
        // Count this failed re-link. A fully-elapsed cooldown starts a fresh burst
        // so the user gets RESCAN_MAX_ATTEMPTS quick tries again after the wait.
        if (
          this.rescanAttempts >= RESCAN_MAX_ATTEMPTS &&
          Date.now() - this.rescanFlaggedAt >= RESCAN_COOLDOWN_MS
        ) {
          this.rescanAttempts = 0;
        }
        // Same durable test as credsLostRepeat above: announce (and flip the DB)
        // only for an instance the DB still believes is ONLINE. Using the
        // in-memory requiresRescan here would re-announce after every 5-minute
        // eviction and after every restart.
        const firstDetection = !credsLostRepeat;
        this.rescanAttempts++;
        this.stateConnection.requiresRescan = true;
        this.rescanFlaggedAt = Date.now();
        this.logger.warn(
          `creds lost for paired instance - re-scan required ` +
            `(attempt ${this.rescanAttempts}/${RESCAN_MAX_ATTEMPTS}` +
            `${this.rescanAttempts >= RESCAN_MAX_ATTEMPTS ? ', cooldown active' : ''})`,
        );
        // Only act on the first detection of an episode — otherwise a zombie
        // instance spams the DB + webhook on every poke.
        if (firstDetection) {
          // Flip the instance OFFLINE in Postgres. The backend connect-poller only
          // pokes ONLINE instances, so this stops it rebuilding a doomed socket for
          // this instance — killing the "428 Reconnecting" storm at its source. A
          // later user-driven re-scan sets it back ONLINE on the 'open' handler.
          this.instance.connectionStatus = 'OFFLINE';
          this.repository.instance
            .update({
              where: { id: this.instance.id },
              data: { connectionStatus: 'OFFLINE' },
            })
            .catch((err) =>
              this.logger.error('failed to mark creds-lost instance OFFLINE', err),
            );
          // One accurate alert per episode (the drain can prompt a re-scan).
          this.sendDataWebhook('statusInstance', {
            instance: this.instance.name,
            status: 'requiresRescan',
          });
        }
      } else if (neverPaired && !isRestartRequired) {
        // Never-paired socket closed without a scan (QR timeout / transient).
        // Do NOT auto-reconnect — that's the loop the backend's connect-polling
        // would otherwise spin forever. The socket already closed (that's why
        // we're here), so we simply stop. A fresh /instance/connect starts a
        // new QR session on demand. restartRequired is handled by the else.
        this.logger.info('unpaired instance closed - not reconnecting');
      } else if (
        isRestartRequired &&
        Date.now() - this.lastRestartReconnectAt > RESTART_REQUIRED_FAST_WINDOW_MS
      ) {
        // Post-scan (or server-requested) stream restart: reconnect now. See
        // RESTART_REQUIRED_FAST_WINDOW_MS for why a repeat goes through the backoff below.
        this.lastRestartReconnectAt = Date.now();
        this.scheduleReconnect({ immediate: true });
      } else {
        // Paired instance, or a restartRequired repeating inside the fast window →
        // continuous self-healing reconnect (jittered backoff, reschedules itself if
        // an attempt throws).
        this.scheduleReconnect();
      }
    }

    if (connection === 'open') {
      // Successful connection — clear the backoff so the next unrelated drop
      // starts again from the base delay instead of an inflated one, and cancel
      // any pending reconnect timer (the live socket owns the loop now).
      this.stopReconnect();
      // Do NOT clear the backoff here. See STABLE_CONNECTION_MS: a conflict/replaced
      // flap reaches 'open' every cycle, so an immediate reset holds reconnectAttempts
      // at 1 forever - the delay stays at its ~3s base and the quiet threshold is
      // unreachable, which is what turns a transient conflict into a permanent storm.
      // Arm it instead, and only reset if the socket is still open when it fires.
      this.stableTimer = setTimeout(() => {
        this.stableTimer = undefined;
        if (this.stateConnection.state === 'open') {
          this.reconnectAttempts = 0;
        }
      }, STABLE_CONNECTION_MS);
      // Recovered — drop the re-scan gate so future drops reconnect normally.
      this.stateConnection.requiresRescan = false;
      this.rescanFlaggedAt = 0;
      this.rescanAttempts = 0;
      this.instance.ownerJid = this.client.user.id.replace(/:\d+/, '');
      this.instance.connectionStatus = 'ONLINE';

      const timing = this.connectTiming;
      this.connectTiming = undefined;
      if (timing) {
        this.logger.info(
          `connection open ${Date.now() - timing.startedAt}ms after connect started ` +
            `(auth state loaded at ${timing.authMs ?? '?'}ms, socket built at ${timing.socketMs ?? '?'}ms)`,
        );
      }

      // ONLINE and the owner are persisted the moment the socket opens. The profile picture used
      // to be awaited first — a WhatsApp round trip — which held back this write (what codechat's
      // fetchInstances reports) and everything below it, on every connect including right after a
      // QR scan. Nothing waits on the picture, so it is fetched alongside and saved when it lands.
      this.repository.instance
        .update({
          where: { id: this.instance.id },
          data: {
            ownerJid: this.instance.ownerJid,
            connectionStatus: this.instance.connectionStatus,
          },
        })
        .catch((err) => this.logger.error(err));

      const socketAtOpen = this.client;
      const pictureStartedAt = Date.now();
      this.profilePicture(this.instance.ownerJid)
        .then(({ profilePictureUrl }) => {
          // A newer socket owns the instance now; its own 'open' fetches and saves the picture.
          if (this.client !== socketAtOpen) return;
          this.instance.profilePicUrl = profilePictureUrl;
          this.logger.debug(`profile picture fetched in ${Date.now() - pictureStartedAt}ms`);
          return this.repository.instance.update({
            where: { id: this.instance.id },
            data: { profilePicUrl: profilePictureUrl },
          });
        })
        .catch((err) => this.logger.error(err));

      // Subscribe to live updates for all known newsletter channels.
      // This causes WhatsApp to push recent activity for each channel,
      // which flows through upsertMessage → processMessage → chats.update
      // → our handler saves/enriches them in DB automatically.
      this.repository.chat
        .findMany({
          where: { instanceId: this.instance.id, remoteJid: { contains: '@newsletter' } },
          select: { remoteJid: true },
          distinct: ['remoteJid'],
        })
        .then(async (chats) => {
          for (const { remoteJid } of chats) {
            try {
              await this.client.subscribeNewsletterUpdates(remoteJid);
            } catch { /* best-effort */ }
          }
        })
        .catch(() => {});

      // Re-assert presence subscriptions for every live watch — they did not
      // survive the previous socket. Throttled inside the watcher.
      this.presenceWatcher.onConnectionOpen();

      this.instanceQr.base64 = undefined;
      this.instanceQr.code = undefined;

      this.logger.info('instance started');
    }
  }

  private async getMessage(key: PrismType.Message, full = false) {
    try {
      key.instanceId = this.instance.id;
      const message = await this.repository.message.findFirst({
        where: key as any,
      });
      const webMessageInfo: Partial<proto.WebMessageInfo> = {
        key: {
          id: message.keyId,
          remoteJid: message.keyRemoteJid,
          fromMe: message.keyFromMe,
        },
        message: {
          [message.messageType]: message.content,
        },
      };
      if (full) {
        return webMessageInfo;
      }
      return webMessageInfo.message;
    } catch (error) {
      return { conversation: '' };
    }
  }

  /**
   * What Baileys calls when a recipient asks for a message to be re-sent (decryption retry).
   *
   * Separate from getMessage, which takes database-shaped fields: Baileys passes a WhatsApp
   * key (remoteJid / id / fromMe), and used to be handed getMessage unbound, so the lookup
   * threw on `this` and fell back to `{ conversation: '' }` — an empty message offered for
   * the retry. Returning undefined when the message is unknown lets Baileys skip it instead.
   * An arrow function so `this` survives being passed to the socket config.
   */
  private getMessageForRetry = async (
    key: proto.IMessageKey,
  ): Promise<proto.IMessage | undefined> => {
    if (!key?.id || !this.instance?.id) return undefined;
    try {
      const message = await this.repository.message.findFirst({
        where: {
          instanceId: this.instance.id,
          keyId: key.id,
          ...(key.remoteJid ? { keyRemoteJid: key.remoteJid } : {}),
        },
        orderBy: { messageTimestamp: 'desc' },
      });
      if (!message?.content) return undefined;
      // A re-sent poll must carry its secret again, or the recipient can never vote on it.
      const secret = (message.content as Record<string, unknown>)[POLL_SECRET_KEY];
      return {
        [message.messageType]: withoutPollSecret(message.content),
        ...(typeof secret === 'string'
          ? { messageContextInfo: { messageSecret: Buffer.from(secret, 'base64') } }
          : {}),
      } as proto.IMessage;
    } catch {
      return undefined;
    }
  };

  private async defineAuthState() {
    if (this.configService.get<ProviderSession>('PROVIDER')?.ENABLED) {
      return await this.authStateProvider.authStateProvider(this.instance.name);
    }

    // Store session in PostgreSQL so it survives Docker restarts/crashes.
    // Falls back to file system only when instance.id is unavailable (should not happen in practice).
    if (this.instance?.id) {
      return await useDatabaseAuthState(this.repository, this.instance.id);
    }

    return await useMultiFileAuthState(join(INSTANCE_DIR, this.instance.name));
  }

  private async setSocket() {
    this.endSession = false;

    this.authState = await this.defineAuthState();
    if (this.connectTiming) this.connectTiming.authMs = Date.now() - this.connectTiming.startedAt;

    const { version } = fetchLatestBaileysVersionV2();
    const session = this.configService.get<ConfigSessionPhone>('CONFIG_SESSION_PHONE');
    const browser: WABrowserDescription = !this.phoneNumber
      ? [session.CLIENT, session.NAME, release()]
      : Browsers.macOS('Chrome');

    let { EXPIRATION_TIME } = this.configService.get<QrCode>('QRCODE');
    const CONNECTION_TIMEOUT = this.configService.get<number>('CONNECTION_TIMEOUT');

    if (this.phoneNumber) {
      EXPIRATION_TIME = CONNECTION_TIMEOUT;
    }

    const proxy = this.configService.get<EnvProxy>('PROXY');
    const agents = createProxyAgents(proxy?.WS, proxy?.FETCH);

    const log = this.logger.log.child({ context: 'baileys' });
    log.level = this.configService.get<LogLevel>('BAILEYS_LOG_LEVEL');

    const socketConfig: UserFacingSocketConfig = {
      auth: {
        creds: this.authState.state.creds,
        keys: makeCacheableSignalKeyStore(
          this.authState.state.keys,
          log.child({ 'auth-creds': true }),
        ),
      },
      agent: agents?.wsAgent,
      fetchAgent: agents?.fetchAgent,
      logger: log,
      browser,
      version,
      connectTimeoutMs: CONNECTION_TIMEOUT * 1000,
      qrTimeout: EXPIRATION_TIME * 1000,
      emitOwnEvents: true,
      msgRetryCounterCache: this.msgRetryCounterCache,
      retryRequestDelayMs: 5 * 1000,
      maxMsgRetryCount: 1000,
      getMessage: this.getMessageForRetry,
      generateHighQualityLinkPreview: true,
      syncFullHistory: true,
      userDevicesCache: this.userDevicesCache,
      transactionOpts: { maxCommitRetries: 5, delayBetweenTriesMs: 50 },
    };
    // On for every instance unless ACK_STATUS_PERCENT turns it down (utils/status-ack.ts).
    this.ackStatusEnabled = shouldAckStatus(this.instance.name);

    const socket = makeWASocket(socketConfig);
    if (this.connectTiming) this.connectTiming.socketMs = Date.now() - this.connectTiming.startedAt;
    return socket;
  }

  public async reloadConnection(): Promise<WASocket> {
    try {
      await new Promise((resolve) => {
        this.client.ws?.once('close', resolve);
        this.client.ws?.['socket']?.['terminate']?.();
      });
      this.client.ws['socket'] = null;
      await this.client.ws.connect();

      return this.client;
    } catch (error) {
      this.logger.error(error);
      throw new InternalServerErrorException(error?.toString());
    }
  }

  public async connectToWhatsapp(): Promise<WASocket> {
    // No socket until this process owns the socket lease: during a deploy the outgoing
    // process still holds these credentials (see utils/socket-lease.ts). Free once held.
    if (!socketLease.isHeld) {
      await socketLease.ready();
    }
    // In-flight guard (synchronous: nothing awaits between this check and marking
    // 'connecting'): if a connection attempt
    // is already running for this instance, return the existing socket instead
    // of opening a second one. The backend polls /instance/connect every ~90s;
    // without this, a poll landing mid-(re)connect spawns a duplicate socket on
    // the same creds → WhatsApp 'conflict: replaced' → endless flap storm.
    if (this.stateConnection.state === 'connecting') {
      this.logger.warn('connectToWhatsapp skipped — attempt already in progress');
      return this.client;
    }
    this.stateConnection.state = 'connecting';
    this.connectTiming = { startedAt: Date.now() };

    try {
      // Tear down any existing socket first. Two live sockets on the same
      // session → WhatsApp sends 440 connectionReplaced → reconnect storm +
      // RAM spike. Detach all listeners so the old socket's close event does
      // NOT trigger our connectionUpdate/reconnect handler.
      if (this.client) {
        try {
          this.client.ev.removeAllListeners('connection.update');
          this.client.ev.removeAllListeners('creds.update');
          this.client.ev.removeAllListeners('messaging-history.set');
          this.client.ev.removeAllListeners('messages.upsert');
          this.client.ws?.removeAllListeners?.();
          this.client.end(undefined);
        } catch { /* best-effort */ }
        this.client = undefined;
      }

      // Mark connecting synchronously so a concurrent /instance/connect call
      // sees 'connecting' (not the initial 'close') and won't spawn a 2nd socket.
      this.stateConnection.state = 'connecting';

      this.instanceQr.count = 0;
      await this.loadWebhook();

      // Cap concurrent socket construction process-wide. Each setSocket() builds
      // a WASM signal repo whose memory the arena never returns to the OS, so RSS
      // tracks the peak number built at once. Throttling bursts (boot, poll waves)
      // keeps that peak bounded while GC reclaims churned sockets in between.
      await connectLimiter.acquire();
      try {
        this.client = await this.setSocket();
        this.eventHandler();
        // Calls answered in the CRM: hand this socket's call stanzas to the call workers.
        const self = this;
        voipSupervisor.attach({
          instanceName: this.instanceName,
          get client() {
            return self.client;
          },
          get webhook() {
            return self.webhook;
          },
        });
      } finally {
        connectLimiter.release();
      }

      return this.client;
    } catch (error) {
      // Reset state so a stuck 'connecting' doesn't block future reconnects.
      this.stateConnection.state = 'close';
      this.logger.error(error);
      throw new InternalServerErrorException(error?.toString());
    }
  }

  /**
   * Live channel auto-register.
   *
   * A followed newsletter's posts arrive on an already-connected socket via
   * `messages.upsert`, but that path only saves the Message — it never creates
   * the `@newsletter` Chat row (those rows otherwise come only from
   * `chats.upsert` / the on-connect history sync). So without a reconnect a
   * channel never shows up in the Chat table. Here we upsert the Chat row on
   * the first live post, enriched via `newsletterMetadata`, mirroring the
   * `chats.upsert` shape and emitting the same channel.upsert events.
   */
  private async ensureNewsletterChat(jid: string) {
    try {
      const existing = await this.repository.chat.findFirst({
        where: { remoteJid: jid, instanceId: this.instance.id },
        select: { id: true },
      });
      if (existing) return;

      let content: any = { id: jid };
      try {
        const meta = await this.client.newsletterMetadata('jid', jid);
        if (meta) content = meta;
      } catch { /* best-effort enrichment */ }

      let create: PrismType.Chat;
      try {
        create = await this.repository.chat.create({
          data: { remoteJid: jid, content, instanceId: this.instance.id },
        });
      } catch (err: any) {
        // Concurrent post created it first (unique instanceId+remoteJid) — done.
        if (err?.code === 'P2002') return;
        throw err;
      }

      this.ws.send(this.instance.name, 'chats.upsert', [create]);
      await this.sendDataWebhook('chatsUpsert', [create]);

      const channelPayload = { remoteJid: jid, metadata: content };
      this.ws.send(this.instance.name, 'channel.upsert', channelPayload);
      await this.sendDataWebhook('channelUpsert', channelPayload);

      this.logger.info(`channel auto-registered from live post: ${jid}`);
    } catch (error) {
      this.logger.warn('ensureNewsletterChat failed', error);
    }
  }

  private readonly chatHandle = {
    'chats.upsert': async (chats: Chat[]) => {
      // Collected across the loop and posted once at the end. A history sync hands us
      // every followed newsletter in a single chats.upsert, and one awaited POST per
      // channel put hundreds of undeduped entries into the backend's per-instance
      // ordered lane, where connectionUpdate for other instances queues behind them.
      // The backend has always normalised this event with `Array.isArray(data) ? data
      // : [data]`, so a batch is accepted by old and new consumers alike.
      const channelPayloads: { remoteJid: string; metadata: any }[] = [];

      for (const chat of chats) {
        try {
          let item: any = { ...chat };
          delete item.id;

          const isNewsletter = isJidNewsletter(chat.id);

          // Always process newsletter chats regardless of CHATS flag
          if (isNewsletter) {
            try {
              const meta = await this.client.newsletterMetadata('jid', chat.id);
              if (meta) item = meta;
            } catch { /* best-effort */ }
          } else if (!this.databaseOptions.DB_OPTIONS.CHATS) {
            continue;
          }

          const list: PrismType.Chat[] = [];
          const find = await this.repository.chat.findFirst({
            where: {
              remoteJid: chat.id,
              instanceId: this.instance.id,
            },
          });
          if (!find) {
            const create = await this.repository.chat.create({
              data: {
                remoteJid: chat.id,
                content: toJsonValue(item) as any,
                instanceId: this.instance.id,
              },
            });
            list.push(create);
          } else {
            // Never trade resolved channel metadata for a thinner payload. When the
            // newsletterMetadata lookup above fails — rate limit, not yet synced, a
            // transient socket error — `item` is still the bare chat event, and writing
            // that over a good record loses a name and description WhatsApp will not
            // hand back on request. There is no API to list an account's channels, so
            // what we already hold is the only copy. Keep it and let the next event,
            // or the prewarm sweep, enrich again.
            const wouldDowngrade =
              isNewsletter &&
              !this.normalizeNewsletterMeta(item) &&
              !!this.normalizeNewsletterMeta(find.content as any);

            if (wouldDowngrade) {
              this.logger.warn(
                `chats.upsert: keeping stored metadata for ${chat.id} — incoming payload has none`,
              );
              list.push(find);
            } else {
              const update = await this.repository.chat.update({
                where: {
                  id: find.id,
                },
                data: {
                  content: toJsonValue(item) as any,
                  updatedAt: new Date(),
                },
              });
              list.push(update);
            }
          }
          this.ws.send(this.instance.name, 'chats.upsert', list);
          await this.sendDataWebhook('chatsUpsert', list);

          if (isNewsletter) {
            // Publish what is actually stored, not what arrived. When the lookup failed
            // and the stored record was kept, announcing the bare event would tell every
            // consumer this channel has no name and no subscribers.
            const stored = list[0]?.content;
            const metadata = this.normalizeNewsletterMeta(item)
              ? item
              : (this.normalizeNewsletterMeta(stored as any) ? stored : item);
            // The local websocket hub stays per-channel and keeps the full blob: it is
            // an in-process emit with no queue behind it, so it costs nothing to send,
            // and its subscribers expect one event per channel.
            this.ws.send(this.instance.name, 'channel.upsert', { remoteJid: chat.id, metadata });
            channelPayloads.push({
              remoteJid: chat.id,
              metadata: this.trimNewsletterMetaForWebhook(metadata),
            });
          }
        } catch (error) {
          this.logger.error(error);
        }
      }

      if (channelPayloads.length) {
        await this.sendDataWebhook('channelUpsert', channelPayloads);
      }
    },

    'chats.update': async (
      chats: Partial<
        proto.IConversation & {
          lastMessageRecvTimestamp?: number;
        } & {
          conditional: (bufferedData: BufferedEventData) => boolean;
        }
      >[],
    ) => {
      if (!this.databaseOptions.DB_OPTIONS.CHATS) return;

      const chatsRaw: PrismType.Chat[] = chats.map((chat) => {
        const item = { ...chat };
        delete item.id;
        return {
          remoteJid: chat.id,
          instanceId: this.instance.id,
          content: toJsonValue(item),
        } as PrismType.Chat;
      });
      this.ws.send(this.instance.name, 'chats.update', chatsRaw);
      await this.sendDataWebhook('chatsUpdated', chatsRaw);
      chatsRaw.forEach((chat) => {
        this.repository.chat
          .findFirst({
            where: {
              instanceId: this.instance.id,
              remoteJid: chat.remoteJid,
            },
          })
          .then((result) => {
            if (result?.id) {
              // chats.update carries only the fields that changed (unreadCount, archived, ...),
              // so replacing content wiped everything else the chat had. Merge instead.
              const merged = {
                ...((result.content as Record<string, unknown>) ?? {}),
                ...((chat.content as Record<string, unknown>) ?? {}),
              };
              this.repository.chat
                .update({
                  where: {
                    id: result.id,
                  },
                  data: {
                    content: toJsonValue(merged),
                    updatedAt: new Date(),
                  },
                })
                .catch(null);
            } else {
              this.repository.chat
                .create({
                  data: {
                    remoteJid: chat.remoteJid,
                    content: chat.content,
                    updatedAt: new Date(),
                    instanceId: this.instance.id,
                  },
                })
                .catch((err) => this.logger.error(err));
            }
          })
          .catch((err) => this.logger.error(err));
      });
    },

    'chats.delete': async (chats: string[]) => {
      await this.sendDataWebhook('chatsDeleted', [...chats]);
      for (const chat of chats) {
        // Clearing a channel from the chat list is not unfollowing it, and the row is
        // the only record of the JID — WhatsApp will not enumerate an account's
        // channels, so a deleted one cannot be rediscovered without the user opening
        // it again. Keep newsletters; a normal chat carries no such cost.
        if (isJidNewsletter(chat)) {
          this.logger.info(`chats.delete: keeping newsletter row for ${chat}`);
          continue;
        }
        const c = await this.repository.chat.findFirst({
          where: {
            remoteJid: chat,
            instanceId: this.instance.id,
          },
        });
        if (c) {
          await this.repository.chat.delete({
            where: {
              id: c.id,
            },
          });
        }
      }
    },
  };

  private readonly contactHandle = {
    'contacts.upsert': async (contacts: Contact[]) => {
      if (!this.databaseOptions.DB_OPTIONS.CONTACTS) return;

      for (const contact of contacts) {
        const list: PrismType.Contact[] = [];
        try {
          const find = await this.repository.contact.findFirst({
            where: { remoteJid: contact.id, instanceId: this.instance.id },
          });
          if (!find) {
            const create = await this.repository.contact.create({
              data: {
                remoteJid: contact.id,
                pushName: contact?.name || contact.id,
                profilePicUrl: null,
                instanceId: this.instance.id,
              },
            });
            list.push(create);
          } else {
            list.push(find);
          }
          this.ws.send(this.instance.name, 'contacts.upsert', list);
          await this.sendDataWebhook('contactsUpsert', list);
        } catch (error) {
          this.logger.error(error);
        }
      }
    },

    'contacts.update': async (contacts: Partial<Contact>[]) => {
      if (!this.databaseOptions.DB_OPTIONS.CONTACTS) return;

      for (const contact of contacts) {
        const list: PrismType.Contact[] = [];
        try {
          const find = await this.repository.contact.findFirst({
            where: { remoteJid: contact.id, instanceId: this.instance.id },
          });
          if (!find) {
            const create = await this.repository.contact.create({
              data: {
                remoteJid: contact.id,
                pushName: contact?.name || contact.id,
                profilePicUrl: null,
                instanceId: this.instance.id,
              },
            });
            list.push(create);
          } else if (contact?.name && contact.name !== find.pushName) {
            // A saved contact renamed on the phone: keep the address-book name current (a WhatsApp
            // Status to "all my contacts" goes by it).
            list.push(
              await this.repository.contact.update({ where: { id: find.id }, data: { pushName: contact.name } }),
            );
          } else {
            list.push(find);
          }
          this.ws.send(this.instance.name, 'contacts.upsert', list);
          await this.sendDataWebhook('contactsUpsert', list);
        } catch (error) {
          this.logger.error(error);
        }
      }
    },
  };

  // ── Message warehouse ────────────────────────────────────────────────────────
  // A number flagged for it (externalAttributes.warehouse, set by the CRM for its members) keeps
  // every message here: live, sent, history, and their updates, each once. NEW_MESSAGE still keeps
  // every number's, as before.

  private warehouseOn = false;
  private warehouseReadAt = 0;

  /** Whether this number's messages are kept (re-read from its record at most once a minute). */
  private async keepsMessages(): Promise<boolean> {
    if (this.databaseOptions.DB_OPTIONS.NEW_MESSAGE) return true;
    if (Date.now() - this.warehouseReadAt > 60_000 && this.instance?.id) {
      this.warehouseReadAt = Date.now();
      const row = await this.repository.instance
        .findUnique({ where: { id: this.instance.id }, select: { externalAttributes: true } })
        .catch(() => null);
      this.warehouseOn = Boolean((row?.externalAttributes as Record<string, unknown> | null)?.warehouse);
    }
    return this.warehouseOn;
  }

  /** Turns keeping this number's messages on or off (the CRM's members). */
  public async setWarehouse(enabled: boolean) {
    const row = await this.repository.instance.findUnique({
      where: { id: this.instance.id },
      select: { externalAttributes: true },
    });
    const attrs = { ...((row?.externalAttributes as Record<string, unknown>) ?? {}), warehouse: enabled };
    await this.repository.instance.update({ where: { id: this.instance.id }, data: { externalAttributes: attrs } });
    this.warehouseOn = enabled;
    this.warehouseReadAt = Date.now();
    return { warehouse: enabled };
  }

  /** Stores one message once; a copy already there is that row. Never throws. */
  private async saveMessage(data: PrismType.Message): Promise<number | undefined> {
    try {
      const { id } = await this.repository.message.create({ data });
      return id;
    } catch (error) {
      if ((error as { code?: string })?.code === 'P2002') {
        const found = await this.repository.message
          .findFirst({ where: { instanceId: this.instance.id, keyId: data.keyId }, select: { id: true } })
          .catch(() => null);
        return found?.id;
      }
      this.logger.warn(`Keeping a message failed: ${(error as Error)?.message}`);
      return undefined;
    }
  }

  /**
   * The ids a one-to-one chat goes by: its number and its private id (…@lid), whichever is known,
   * and the one WhatsApp keeps the chat under here (a business is often kept by its private id
   * only, so asking by number found none of its messages).
   */
  private async chatIdsOf(jid: string): Promise<{ pn: string | null; lid: string | null; chatJid: string }> {
    if (jid.endsWith('@g.us') || jid.endsWith('@newsletter')) return { pn: null, lid: null, chatJid: jid };
    // What this number's links (this one and those before it) know of the chat.
    const id = { in: await this.sameNumberInstanceIds() };
    if (jid.endsWith('@lid')) {
      const chat = await this.repository.chat.findFirst({ where: { instanceId: id, remoteJid: jid }, select: { content: true } });
      const known = (chat?.content as { pnJid?: unknown } | null)?.pnJid;
      const pn = typeof known === 'string' ? known : await Promise.resolve(this.lidToPn(jid)).catch(() => null);
      return { pn: pn ? jidNormalizedUser(pn) : null, lid: jid, chatJid: jid };
    }
    // By number: the chat kept under a private id that says it stands for this number.
    const byLid = await this.repository.chat.findFirst({
      where: { instanceId: id, remoteJid: { endsWith: '@lid' }, content: { path: ['pnJid'], equals: jid } },
      select: { remoteJid: true },
    });
    let lid = byLid?.remoteJid ?? null;
    if (!lid) {
      const mapped = await Promise.resolve(
        (this.client as any)?.signalRepository?.lidMapping?.getLIDForPN?.(jid),
      ).catch(() => null);
      lid = typeof mapped === 'string' ? jidNormalizedUser(mapped) : null;
    }
    const byPn = await this.repository.chat.findFirst({ where: { instanceId: id, remoteJid: jid }, select: { id: true } });
    return { pn: jid, lid, chatJid: byPn || !byLid ? jid : byLid.remoteJid };
  }

  /**
   * This number's links, this one and the ones before it (each logout and new link is a new
   * instance, whose kept messages would otherwise be out of reach after linking again).
   */
  private async sameNumberInstanceIds(): Promise<number[]> {
    const owner = this.instance.ownerJid || this.client?.user?.id;
    if (!owner) return [this.instance.id];
    const number = jidNormalizedUser(owner);
    const rows = await this.repository.instance
      .findMany({ where: { ownerJid: { in: [number, owner] } }, select: { id: true } })
      .catch(() => []);
    const ids = new Set([this.instance.id, ...rows.map((r) => r.id)]);
    return [...ids];
  }

  /**
   * A chat's kept messages, newest first, older than `before` (unix seconds) when given: what the
   * CRM shows of a chat or group it just added, without asking the phone. In messages.upsert's
   * shape (a poll's secret left out).
   */
  public async chatHistory(data: { jid: string; before?: number; limit?: number }) {
    const limit = Math.min(Math.max(data.limit ?? 100, 1), 500);
    // Its messages under either id (kept by number, or by private id with the number unknown then).
    const ids = await this.chatIdsOf(data.jid);
    const or = [
      ...(ids.pn ? [{ keyRemoteJid: ids.pn }] : []),
      ...(ids.lid ? [{ keyRemoteJid: ids.lid }, { keyLid: ids.lid }] : []),
    ];
    // Kept by any of this number's links, each message once.
    const instances = await this.sameNumberInstanceIds();
    const found = await this.repository.message.findMany({
      where: {
        instanceId: { in: instances },
        ...(or.length > 1 ? { OR: or } : { keyRemoteJid: data.jid }),
        ...(data.before ? { messageTimestamp: { lt: data.before } } : {}),
      },
      orderBy: { messageTimestamp: 'desc' },
      take: limit * Math.min(instances.length, 3),
    });
    const seen = new Set<string>();
    const rows = found.filter((r) => !seen.has(r.keyId) && Boolean(seen.add(r.keyId))).slice(0, limit);
    return {
      messages: rows.map((r) => ({ ...r, content: withoutPollSecret(r.content) })),
      kept: await this.keepsMessages(),
      // The ids it goes by, so a client can match messages that carry only one of them.
      pn: ids.pn,
      lid: ids.lid,
    };
  }

  /**
   * Every chat's kept messages from `since` (unix seconds) on, oldest first, a page at a time:
   * what a client missed while it wasn't hearing from this number (a reconnect, a new link).
   * `after` is the last page's cursor ({ at, id }).
   */
  public async messagesSince(data: { since: number; after?: { at: number; id: number }; limit?: number }) {
    const limit = Math.min(Math.max(data.limit ?? 200, 1), 500);
    const after = data.after;
    const rows = await this.repository.message.findMany({
      where: {
        instanceId: this.instance.id,
        messageTimestamp: { gte: data.since },
        ...(after
          ? {
              OR: [
                { messageTimestamp: { gt: after.at } },
                { messageTimestamp: after.at, id: { gt: after.id } },
              ],
            }
          : {}),
      },
      orderBy: [{ messageTimestamp: 'asc' }, { id: 'asc' }],
      take: limit,
    });
    const last = rows[rows.length - 1];
    return {
      messages: rows.map((r) => ({ ...r, content: withoutPollSecret(r.content) })),
      next: rows.length === limit && last ? { at: last.messageTimestamp, id: last.id } : null,
      kept: await this.keepsMessages(),
    };
  }

  private async syncMessage(messages: PrismType.Message[]) {
    if (messages.length === 0) return;

    const keyIds = messages.map((m) => m.keyId);
    const existing = await this.repository.message.findMany({
      where: { instanceId: this.instance.id, keyId: { in: keyIds } },
      select: { id: true, keyId: true, keyRemoteJid: true },
    });
    const existingSet = new Set(existing.map((m) => m.keyId));
    const toCreate = messages.filter((m) => !existingSet.has(m.keyId));
    if (toCreate.length > 0) {
      // Another copy can land between the check and the write: skipped, not failed.
      await this.repository.message.createMany({ data: toCreate, skipDuplicates: true });
    }
    // Kept before without its secret (from before secrets were kept): this copy brings it, so the
    // message's edits can be read.
    const secrets = messages.filter(
      (m) => existingSet.has(m.keyId) && typeof (m.content as Record<string, unknown> | null)?.[POLL_SECRET_KEY] === 'string',
    );
    if (secrets.length) {
      await this.repository.$executeRaw`
        UPDATE "Message" AS m
        SET content = m.content || jsonb_build_object('messageSecret', s.secret)
        FROM (
          SELECT unnest(${secrets.map((x) => x.keyId)}::text[]) AS "keyId",
                 unnest(${secrets.map((x) => (x.content as Record<string, string>)[POLL_SECRET_KEY])}::text[]) AS secret
        ) AS s
        WHERE m."instanceId" = ${this.instance.id} AND m."keyId" = s."keyId" AND NOT (m.content ? 'messageSecret')`.catch(
        () => undefined,
      );
    }
    // Kept before without its chat (an older group's id wasn't recognised): this copy names it.
    const incoming = new Map(messages.map((m) => [m.keyId, m.keyRemoteJid]));
    for (const row of existing) {
      const jid = incoming.get(row.keyId);
      if (!row.keyRemoteJid && jid)
        await this.repository.message.update({ where: { id: row.id }, data: { keyRemoteJid: jid } }).catch(() => undefined);
    }
    // One kept already, fetched again with its reactions as they are now: those brought up to date
    // (only those rows are read in full).
    const withReactions = new Set(
      messages
        .filter((m) => {
          const c = m.content as { historyReactions?: unknown; historyPin?: unknown } | null;
          return existingSet.has(m.keyId) && Boolean(c?.historyReactions || c?.historyPin);
        })
        .map((m) => m.keyId),
    );
    if (!withReactions.size) return;
    const rows = await this.repository.message.findMany({
      where: { instanceId: this.instance.id, keyId: { in: [...withReactions] } },
      select: { id: true, keyId: true, content: true },
    });
    const stored = new Map(rows.map((m) => [m.keyId, m]));
    for (const m of messages) {
      const incoming = m.content as { historyReactions?: unknown; historyPin?: unknown } | null;
      const row = stored.get(m.keyId);
      if (!incoming || !row || !row.content || typeof row.content !== 'object' || Array.isArray(row.content)) continue;
      const kept = row.content as { historyReactions?: unknown; historyPin?: unknown };
      // Reactions and the pin as they are now, where they changed.
      const next = {
        ...(incoming.historyReactions ? { historyReactions: incoming.historyReactions } : {}),
        ...(incoming.historyPin ? { historyPin: incoming.historyPin } : {}),
      };
      if (
        JSON.stringify(kept.historyReactions ?? null) === JSON.stringify(next.historyReactions ?? kept.historyReactions ?? null) &&
        JSON.stringify(kept.historyPin ?? null) === JSON.stringify(next.historyPin ?? kept.historyPin ?? null)
      )
        continue;
      await this.repository.message
        .update({ where: { id: row.id }, data: { content: toJsonValue({ ...row.content, ...next }) } })
        .catch(() => undefined);
    }
  }

  private async enrichOneNewsletter(jid: string) {
    const meta = await this.client.newsletterMetadata('jid', jid);
    if (!meta) return;
    const existing = await this.repository.chat.findFirst({
      where: { instanceId: this.instance.id, remoteJid: jid },
    });
    if (existing) {
      await this.repository.chat.update({
        where: { id: existing.id },
        data: { content: meta as any },
      });
      this.ws.send(this.instance.name, 'channel.update', { remoteJid: jid, metadata: meta });
      await this.sendDataWebhook('channelUpdated', {
        remoteJid: jid,
        metadata: this.trimNewsletterMetaForWebhook(meta),
      });
    } else {
      await this.repository.chat.create({
        data: { remoteJid: jid, instanceId: this.instance.id, content: meta as any },
      });
      this.ws.send(this.instance.name, 'channel.upsert', { remoteJid: jid, metadata: meta });
      await this.sendDataWebhook('channelUpsert', {
        remoteJid: jid,
        metadata: this.trimNewsletterMetaForWebhook(meta),
      });
    }
  }

  private async enrichNewsletterChats(jids: string[]) {
    for (const jid of jids) {
      try {
        await this.enrichOneNewsletter(jid);
      } catch { /* best-effort */ }
    }
  }

  /** The account's own LID→PN store (contact index: folds a LID-only peer into its phone). */
  /**
   * The newest message seen in each group since this instance started: what fetchHistory counts
   * back from when the caller has no message of the group yet.
   */
  private readonly lastGroupMessage = new Map<
    string,
    { key: WAMessage['key']; at: number; raw: PrismType.Message | null }
  >();
  /** Groups whose newest message changed since it was last saved (flushed once a minute). */
  private readonly lastGroupDirty = new Set<string>();
  private lastGroupFlushTimer: NodeJS.Timeout | undefined;

  /**
   * Saves each changed group's newest message on its chat row (content.slLastMessage), so it
   * outlives a restart: what fetchHistory counts back from when nothing newer is known. One small
   * upsert per active group a minute.
   */
  private scheduleLastGroupFlush() {
    // One timer while there's something to save; none otherwise (nothing kept alive for a
    // number that's gone).
    if (this.lastGroupFlushTimer) return;
    this.lastGroupFlushTimer = setTimeout(() => {
      this.lastGroupFlushTimer = undefined;
      void this.flushLastGroupMessages();
    }, 60_000);
    this.lastGroupFlushTimer.unref?.();
  }

  private async flushLastGroupMessages() {
    if (!this.lastGroupDirty.size || !this.instance?.id) return;
    const jids = [...this.lastGroupDirty];
    this.lastGroupDirty.clear();
    for (const jid of jids) {
      const entry = this.lastGroupMessage.get(jid);
      if (!entry) continue;
      const value = JSON.stringify(entry);
      try {
        await this.repository.$executeRaw`
          INSERT INTO "Chat" ("remoteJid", "instanceId", "content", "updatedAt")
          VALUES (${jid}, ${this.instance.id}, jsonb_build_object('slLastMessage', ${value}::jsonb), now())
          ON CONFLICT ("instanceId", "remoteJid") DO UPDATE
          SET "content" = jsonb_set(coalesce("Chat"."content", '{}'::jsonb), '{slLastMessage}', ${value}::jsonb)`;
      } catch (error) {
        this.logger.warn(`Saving a group's newest message failed: ${(error as Error)?.message}`);
      }
    }
  }

  private readonly lidToPn = (lid: string) =>
    this.client?.signalRepository?.lidMapping?.getPNForLID(lid);

  /**
   * The webhook copy of a one-to-one message, with the other person's phone-number jid as
   * `keyRemoteJidPn`. WhatsApp often addresses a chat by the person's LID alone (no
   * remoteJidAlt), which leaves `keyRemoteJid` empty: a consumer keyed by phone number
   * (stop-on-reply, sequences) then can't tell who wrote. Resolved from the LID mapping here;
   * the stored message is left exactly as it was.
   */
  private async withSenderNumber(messageRaw: PrismType.Message) {
    if (messageRaw.isGroup) return messageRaw;
    if (messageRaw.keyRemoteJid) return { ...messageRaw, keyRemoteJidPn: messageRaw.keyRemoteJid };
    if (!messageRaw.keyLid) return messageRaw;
    const pn = await Promise.resolve(this.lidToPn(messageRaw.keyLid)).catch(() => null);
    return pn ? { ...messageRaw, keyRemoteJidPn: jidNormalizedUser(pn) } : messageRaw;
  }

  private readonly messageHandle = {
    'messaging-history.set': async ({
      messages,
      chats,
      isLatest,
      lidPnMappings,
    }: BaileysEventMap['messaging-history.set']) => {
      if (chats && chats.length > 0) {
        // Everyone this number has a 1:1 chat with, from its past (dates only, no counts).
        const ownerNumber = ownerNumberOf(this.instance.ownerJid || this.client?.user?.id);
        const ownLid = this.client?.user?.lid ? jidNormalizedUser(this.client.user.lid) : undefined;
        const pnForLid = new Map(
          (lidPnMappings ?? [])
            .filter((m) => m?.lid && m?.pn)
            .map((m) => [jidNormalizedUser(m.lid), jidNormalizedUser(m.pn)] as const),
        );
        for (const chat of chats) {
          contactActivity.recordHistoryChat(ownerNumber, chat, ownLid, pnForLid, this.lidToPn);
        }

        const chatsRaw: PrismType.Chat[] = chats.map((chat) => {
          const { id, ...item } = chat as any;
          return {
            remoteJid: id,
            instanceId: this.instance.id,
            content: toJsonValue(item),
          } as PrismType.Chat;
        });
        await this.sendDataWebhook('chatsSet', chatsRaw);
        await this.repository.chat.createMany({ data: chatsRaw, skipDuplicates: true });

      }

      // Process messages if SYNC_MESSAGES enabled
      if (messages && messages.length > 0) {
        const messagesRaw: PrismType.Message[] = [];
        // Members known by private id: their numbers, from this same batch where it says.
        const pnOf = new Map(
          (lidPnMappings ?? [])
            .filter((m) => m?.lid && m?.pn)
            .map((m) => [jidNormalizedUser(m.lid), jidNormalizedUser(m.pn)] as const),
        );
        for (const [, m] of Object.entries(messages)) {
          await this.withGroupNotice(m, pnOf);
          // A message's edit is kept (its message may be read back later): other protocol messages aren't.
          if (
            (m.message?.protocolMessage && !isProtocolEdit(m.message.protocolMessage)) ||
            m.message?.senderKeyDistributionMessage ||
            !m.message
          )
            continue;
          let timestamp = m?.messageTimestamp;
          if (timestamp && typeof timestamp === 'object' && typeof (timestamp as any).toNumber === 'function') {
            timestamp = (timestamp as any).toNumber();
          } else if (timestamp && typeof timestamp === 'object' && 'low' in timestamp) {
            timestamp = Number((timestamp as any).low) || 0;
          } else if (typeof timestamp !== 'number') {
            timestamp = 0;
          }
          const messageType = getContentType(m.message);
          if (!messageType) continue;
          const user = getJidUser(m.key);
          const group = getUserGroup(m.key, m?.participant);
          messagesRaw.push({
            keyId: m.key.id,
            keyFromMe: m.key.fromMe,
            pushName: m?.pushName || m.key.remoteJid.split('@')[0],
            keyRemoteJid: user?.jid,
            keyLid: user?.lid,
            keyParticipant: group?.jid,
            keyParticipantLid: group?.lid,
            messageType,
            content: this.historyContent(m, messageType),
            messageTimestamp: timestamp,
            instanceId: this.instance.id,
            device: getDevice(m.key.id),
          } as PrismType.Message);
        }
        // Voters and reactors known by private id: their numbers, as live ones carry.
        for (const raw of messagesRaw) await this.withVoterNumbers(raw, pnOf);
        await this.withEdits(messagesRaw);
        this.sendDataWebhook(
          'messagesSet',
          messagesRaw.map((r) => ({ ...r, content: withoutPollSecret(r.content) })),
        ).catch(() => null);
        if (this.databaseOptions.DB_OPTIONS.SYNC_MESSAGES || (await this.keepsMessages())) {
          await this.syncMessage(messagesRaw).catch((error) =>
            this.logger.warn(`Keeping history failed: ${(error as Error)?.message}`),
          );
        }
        messages = undefined as any;
        messagesRaw.length = 0;
      }
    },

    'messages.upsert': async ({
      messages,
      type,
    }: {
      messages: WAMessage[];
      type: MessageUpsertType;
    }) => {
      for (const received of messages) {
        await this.withGroupNotice(received);
        if (!received?.message) {
          await this.client.waitForMessage(received.key.id);
          continue;
        }

        // Live channel auto-register: a followed newsletter's post lands here
        // without any reconnect — make sure the channel exists in the Chat table.
        if (isJidNewsletter(received.key.remoteJid)) {
          await this.ensureNewsletterChat(received.key.remoteJid);
        }

        await this.client.sendPresenceUpdate('unavailable');

        let timestamp = received?.messageTimestamp;

        if (
          timestamp &&
          typeof timestamp === 'object' &&
          typeof timestamp.toNumber === 'function'
        ) {
          timestamp = timestamp.toNumber();
        } else if (
          timestamp &&
          typeof timestamp === 'object' &&
          'low' in timestamp &&
          'high' in timestamp
        ) {
          timestamp = Number(timestamp.low) || 0;
        } else if (typeof timestamp !== 'number') {
          timestamp = 0;
        }

        const messageType = getContentType(received.message);
        if (!messageType) {
          // Skip just this message — `return` here would abandon the rest of
          // the batch (e.g. a newsletter post queued after a typeless message).
          continue;
        }

        // The 1:1 "who chatted with whom" index; buffered, so no write here. Our own sends
        // land here too (emitOwnEvents), as 'append' with fromMe.
        contactActivity.record(
          ownerNumberOf(this.instance.ownerJid || this.client?.user?.id),
          received.key,
          messageType,
          timestamp as number,
          this.client?.user?.lid ? jidNormalizedUser(this.client.user.lid) : undefined,
          this.lidToPn,
        );

        if (typeof received.message[messageType] === 'string') {
          received.message[messageType] = {
            text: received.message[messageType],
          } as any;
        }

        if (received.message?.protocolMessage) {
          const m = received.message.protocolMessage;
          if (typeof m?.type === 'number') {
            const typeName =
              proto.Message.ProtocolMessage.Type[m.type as any] ?? 'UNKNOWN_TYPE';
            m.type = typeName as any;
            received.message.protocolMessage = m;
          }
        }

        const user = getJidUser(received.key);
        const group = getUserGroup(received.key, received?.participant);

        const messageRaw = {
          keyId: received.key.id,
          keyFromMe: received.key.fromMe,
          pushName: received.pushName,
          keyRemoteJid: user?.jid,
          keyLid: user?.lid,
          keyParticipant: group?.jid,
          keyParticipantLid: group?.lid,
          messageType,
          content: JSON.parse(
            JSON.stringify(received.message[messageType]),
          ) as PrismType.Prisma.JsonValue,
          messageTimestamp: timestamp,
          instanceId: this.instance.id,
          device: (() => {
            if (isValidUlid(received.key.id)) {
              return 'web';
            }
            return getDevice(received.key.id);
          })(),
          isGroup: isJidGroup(received.key.remoteJid),
        } as PrismType.Message;

        if (
          messageRaw.isGroup &&
          ![
            'protocolMessage',
            'reactionMessage',
            'senderKeyDistributionMessage',
            'pollUpdateMessage',
            'groupNoticeMessage',
            'secretEncryptedMessage',
          ].includes(messageType)
        ) {
          const prev = this.lastGroupMessage.get(received.key.remoteJid);
          const at = Number(timestamp ?? 0);
          if (!prev || prev.at <= at) {
            // Just the key and time (and the message itself only when it's small): one per group.
            const small = JSON.stringify(messageRaw.content ?? null).length < 2000;
            this.lastGroupMessage.set(received.key.remoteJid, {
              key: { id: received.key.id, fromMe: received.key.fromMe, remoteJid: received.key.remoteJid },
              at,
              // Without a poll's secret, as messages always leave here.
              raw: small ? { ...messageRaw, content: withoutPollSecret(messageRaw.content) } : null,
            });
            this.lastGroupDirty.add(received.key.remoteJid);
            this.scheduleLastGroupFlush();
          }
        }

        // A poll keeps its secret so its votes can be read, and cast from here, later; an event
        // so its edits can be read, and made from here.
        const pollSecret =
          (isPollType(messageType) || isEventType(messageType)) && pollSecretOf(received.message);
        if (pollSecret) {
          messageRaw.content[POLL_SECRET_KEY] = pollSecret;
          messageRaw.content[POLL_ADDRESSING_KEY] =
            received.key.addressingMode === 'lid' || isLidUser(received.key.remoteJid)
              ? 'lid'
              : 'pn';
        } else if (EDITED_FIELD[messageType] && messageSecretOf(received)) {
          // A message that can be edited keeps its secret too: WhatsApp encrypts its edits with it.
          messageRaw.content[POLL_SECRET_KEY] = messageSecretOf(received);
        }

        // A vote arrives encrypted: name its choices for the webhook when the poll's secret is
        // known. Without it the payload stays as it always was.
        if (messageType === 'pollUpdateMessage') {
          const vote = await this.readVote(received, user, group);
          if (vote) {
            messageRaw.content['vote'] = { ...(messageRaw.content['vote'] as object), ...vote };
          }
        }

        // So does an event's edit or cancellation: name the new details for the webhook, and keep
        // the stored event current.
        if (
          messageType === 'secretEncryptedMessage' &&
          received.message.secretEncryptedMessage?.secretEncType ===
            proto.Message.SecretEncryptedMessage.SecretEncType.EVENT_EDIT
        ) {
          const eventEdit = await this.readEventEditOf(received, user, group);
          if (eventEdit) {
            messageRaw.content['eventEdit'] = eventEdit;
          }
        }

        // A message's edit: its new words named for the webhook (`messageEdit`), and kept on it.
        if (messageType === 'protocolMessage' || messageType === 'secretEncryptedMessage') {
          const messageEdit = await this.readMessageEditOf(messageRaw);
          if (messageEdit) {
            messageRaw.content['messageEdit'] = messageEdit;
          }
        }

        if (await this.keepsMessages()) {
          const id = await this.saveMessage(messageRaw);
          if (id) messageRaw.id = id;
        }
        messageRaw.content = withoutPollSecret(messageRaw.content);

        if (type === 'append') {
          const find = await this.repository.message.findFirst({
            where: {
              keyId: messageRaw.keyId,
              instanceId: messageRaw.instanceId,
            },
          });

          if (find?.id) {
            messageRaw.id = find.id;
          }
        }

        messageRaw['info'] = { type };

        if (s3Service.BUCKET?.ENABLE) {
          try {
            const media = await this.getMediaMessage(messageRaw, true);
            if (media) {
              const { stream, mediaType, fileName, size } = media;
              const { id, name } = this.instance;
              const mimetype = mime.lookup(fileName).toString();
              const fullName = join(
                `${id}_${name}`,
                messageRaw.keyRemoteJid,
                mediaType,
                fileName,
              );
              await s3Service.uploadFile(fullName, stream, size.fileLength, {
                'Content-Type': mimetype,
                'custom-header-fromMe': String(!!received.key?.fromMe),
                'custom-header-keyRemoteJid': received.key.remoteJid,
                'custom-header-pushName': received?.pushName,
                'custom-header-mediaType': mediaType,
                'custom-header-messageId': messageRaw.keyId,
              });

              const created = await this.repository.media.create({
                data: {
                  messageId: messageRaw.id,
                  type: mediaType,
                  fileName: fullName,
                  mimetype,
                },
              });
              messageRaw.content['mediaUrl'] = await getObjectUrl(created.fileName);
            }
          } catch (error) {
            this.logger.error(error, { desc: 'Error on upload file to s3' });
          }
        }

        const media = await this.isMediaMessage(messageRaw);
        if (media?.mediaMessage) {
          const q = encodeProps({
            mediaKey: messageRaw.content['mediaKey'],
            directPath: messageRaw.content['directPath'],
            url: messageRaw.content['url'],
            mimetype: messageRaw.content['mimetype'],
          });

          /**
           * Add this path to your application's URL for media download
           */
          messageRaw['media'] = {
            path: `/chat/public/${messageType.replace('Message', '')}/download?q=${q}`,
          };
        }

        this.ws.send(this.instance.name, 'messages.upsert', messageRaw);
        await this.sendDataWebhook('messagesUpsert', await this.withSenderNumber(messageRaw));

        this.logger.trace(`type[${type}] - received`, messageRaw);
      }
    },

    /**
     * In a group, WhatsApp says who each of our messages reached and who read it, person by person
     * (a chat's ticks come as messages.update instead). Sent on as messages.update with `receiptOf`:
     * that person, by number where known.
     */
    'message-receipt.update': async (
      updates: { key: WAMessage['key']; receipt: { userJid?: string; readTimestamp?: unknown; receiptTimestamp?: unknown } }[],
    ) => {
      for (const { key, receipt } of updates ?? []) {
        if (!key?.id || !isJidGroup(key.remoteJid) || !receipt?.userJid) continue;
        // Our own other devices reading it: not someone in the group.
        if (this.isSelfParticipant({ id: receipt.userJid })) continue;
        let who = jidNormalizedUser(receipt.userJid);
        if (who.endsWith('@lid')) {
          const pn = await Promise.resolve(this.lidToPn(who)).catch(() => null);
          if (pn) who = jidNormalizedUser(pn);
        }
        const read = Number(receipt.readTimestamp ?? 0);
        const at = read || Number(receipt.receiptTimestamp ?? 0) || Math.floor(Date.now() / 1000);
        await this.sendDataWebhook('messagesUpdated', {
          ...key,
          receiptOf: who,
          status: read ? 'READ' : 'DELIVERY_ACK',
          at,
          dateTime: new Date(),
          instanceId: this.instance.id,
        });
      }
    },

    'messages.update': async (args: WAMessageUpdate[]) => {
      const status = {
        0: 'ERROR',
        1: 'PENDING',
        2: 'SERVER_ACK',
        3: 'DELIVERY_ACK',
        4: 'READ',
        5: 'PLAYED',
      };
      for await (const { key, update } of args) {
        if (update.status === proto.WebMessageInfo.Status.READ && key?.remoteJid) {
          key.remoteJid = key.remoteJid.replace(/:\d+(?=@)/, '');
        }

        if (key.remoteJid !== 'status@broadcast' && !key?.remoteJid?.match(/(:\d+)/)) {
          const message = {
            ...key,
            status: status[update.status],
            dateTime: new Date(),
            instanceId: this.instance.id,
          };

          this.ws.send(this.instance.name, 'messages.update', message);

          await this.sendDataWebhook('messagesUpdated', message);
          if (this.databaseOptions.DB_OPTIONS.MESSAGE_UPDATE || (await this.keepsMessages())) {
            this.repository.message
              .findFirst({
                where: {
                  instanceId: this.instance.id,
                  keyId: key.id,
                },
              })
              .then(async (result) => {
                if (result) {
                  await this.repository.messageUpdate.create({
                    data: {
                      messageId: result.id,
                      status: status[update?.status || 3],
                      dateTime: new Date(),
                    },
                  });
                }
              })
              .catch((error) => this.logger.error(error));
          }
        }
      }
    },
  };

  private readonly groupHandler = {
    'groups.upsert': (groupMetadata: GroupMetadata[]) => {
      void this.emitGroupEvent('groups.upsert', 'groupsUpsert', groupMetadata);
    },

    'groups.update': (groupMetadataUpdate: Partial<GroupMetadata>[]) => {
      void this.emitGroupEvent('groups.update', 'groupsUpdated', groupMetadataUpdate);
    },

    'group-participants.update': (participantsUpdate: {
      id: string;
      author: string;
      authorPn?: string;
      participants: GroupParticipant[];
      action: ParticipantAction;
    }) => {
      // affectsMe tells consumers whether this promote/demote/add/remove changed OUR standing in
      // the group, as opposed to some other member's. Resolved here because identifying ourselves
      // needs both of our identities (see selfIds) — a consumer holding only the phone number
      // cannot do it for lid-addressed groups.
      const payload = {
        ...participantsUpdate,
        affectsMe: (participantsUpdate.participants ?? []).some((p) =>
          this.isSelfParticipant(p),
        ),
      };
      this.ws.send(this.instance.name, 'group-participants.update', payload);
      this.sendDataWebhook('groupsParticipantsUpdated', payload);
    },
  };

  private readonly callHandler = {
    'call.upsert': (call: WACallEvent[]) => {
      call.forEach((c) => {
        this.ws.send(this.instance.name, 'call.upsert', c);
        this.sendDataWebhook('callUpsert', c);
      });
    },
  };

  private readonly onLabel = {
    'labels.association': async (args: BaileysEventMap['labels.association']) => {
      this.sendDataWebhook('labelsAssociation', args);
    },
    'labels.edit': async (args: BaileysEventMap['labels.edit']) => {
      this.sendDataWebhook('labelsEdit', args);
    },
  };

  private eventHandler() {
    if (this.ackStatusEnabled) {
      ackStatusStanzas(this.client as any, this.logger);
      this.logger.info('acking <status> stanzas on this socket');
    }

    // Baileys discards NotificationNewsletterJoin as "unhandled" without emitting any event.
    // We intercept the raw mex notification on the same ws event bus Baileys itself uses.
    //
    // CB: event format: `CB:${tag},${attrKey}:${attrVal},${firstChildTag}`
    // For mex notifications: tag=notification, attrs.type=mex → fires 'CB:notification,type:mex'
    //
    // The legacy mex handler (which handles Join/Leave) stores operation in JSON content body,
    // not in attrs.op_name. Payload node is either child 'mex' (with content) or child 'update'.
    this.client.ws.on('CB:notification,type:mex', async (node: any) => {
      try {
        // Mirror Baileys' handleLegacyMexNewsletterNotification node-parsing exactly
        const mexNode = getBinaryNodeChild(node, 'mex');
        const updateNode = mexNode?.content
          ? null
          : getBinaryNodeChild(node, 'update') ?? node;
        const payloadNode = mexNode?.content ? mexNode : updateNode;
        if (!payloadNode?.content || Array.isArray(payloadNode.content)) return;

        const contentBuf = Buffer.isBuffer(payloadNode.content)
          ? payloadNode.content
          : Buffer.from(payloadNode.content as any);
        const data = JSON.parse(contentBuf.toString());

        // operation is in data.operation or payloadNode.attrs.op_name (newer format)
        const operation: string = data?.operation ?? payloadNode?.attrs?.op_name ?? '';
        if (operation !== 'NotificationNewsletterJoin') return;

        const updates: { jid?: string }[] = data?.updates ?? [];
        for (const update of updates) {
          const jid = update?.jid;
          if (!jid || !isJidNewsletter(jid)) continue;

          const existing = await this.repository.chat.findFirst({
            where: { instanceId: this.instance.id, remoteJid: jid },
          });
          if (!existing) {
            let content: any = undefined;
            try {
              content = await this.client.newsletterMetadata('jid', jid);
            } catch { /* best-effort */ }
            await this.repository.chat.create({
              data: { remoteJid: jid, instanceId: this.instance.id, content: content ?? undefined },
            });
            this.ws.send(this.instance.name, 'channel.upsert', { remoteJid: jid, metadata: content });
            await this.sendDataWebhook('channelUpsert', {
              remoteJid: jid,
              metadata: this.trimNewsletterMetaForWebhook(content),
            });
            this.logger.info(`newsletter joined/created from phone saved: ${jid}`);
          }
        }
      } catch (err) {
        this.logger.warn('newsletter-join-sync failed', err);
      }
    });

    this.client.ev.process(async (events) => {
      if (!this.endSession) {
        // Start the credentials save before connection.update from the same batch is handled.
        // After a QR scan both arrive together — the new pairing and the 515 restart — and the
        // restart reconnects straight away, reloading credentials from Postgres. Registering the
        // save first is what lets that reconnect wait for it (waitForPendingCredsSaves).
        const credsSave = events?.['creds.update'] ? this.trackCredsSave() : undefined;

        if (events?.['connection.update']) {
          this.connectionUpdate(events['connection.update']);
        }

        if (credsSave) {
          await credsSave;
        }

        if (events?.['messaging-history.set']) {
          const payload = events['messaging-history.set'];
          this.messageHandle['messaging-history.set'](payload);
        }

        if (events?.['messages.upsert']) {
          const payload = events['messages.upsert'];
          this.messageHandle['messages.upsert'](payload);
        }

        if (events?.['messages.update']) {
          const payload = events['messages.update'];
          this.messageHandle['messages.update'](payload);
        }

        if (events?.['message-receipt.update']) {
          const payload = events['message-receipt.update'];
          this.messageHandle['message-receipt.update'](payload as any);
        }

        if (events?.['presence.update']) {
          const payload = events['presence.update'];
          // Feed the cache/watches first: an online-trigger send must not wait on
          // a webhook POST that may be slow or disabled.
          this.presenceWatcher.handleUpdate(payload as any);
          this.ws.send(this.instance.name, 'presence.update', payload);
          this.sendDataWebhook('presenceUpdated', payload);
        }

        if (events?.['groups.upsert']) {
          const payload = events['groups.upsert'];
          this.groupHandler['groups.upsert'](payload);
        }

        if (events?.['groups.update']) {
          const payload = events['groups.update'];
          this.groupHandler['groups.update'](payload);
        }

        if (events?.['group-participants.update']) {
          const payload = events['group-participants.update'];
          this.groupHandler['group-participants.update'](payload as any);
        }

        // Channel (newsletter) live updates — analog of groups.update. Baileys
        // emits these when a followed channel's settings/participants change;
        // re-enrich the Chat row and fire the channel.update webhook.
        if (events?.['newsletter-settings.update']) {
          const { id } = events['newsletter-settings.update'] as any;
          if (id) this.enrichOneNewsletter(id).catch(() => null);
        }

        if (events?.['newsletter-participants.update']) {
          const { id } = events['newsletter-participants.update'] as any;
          if (id) this.enrichOneNewsletter(id).catch(() => null);
        }

        if (events?.['chats.upsert']) {
          const payload = events['chats.upsert'];
          this.chatHandle['chats.upsert'](payload);
        }

        if (events?.['chats.update']) {
          const payload = events['chats.update'];
          this.chatHandle['chats.update'](payload);
        }

        if (events?.['chats.delete']) {
          const payload = events['chats.delete'];
          this.chatHandle['chats.delete'](payload);
        }

        if (events?.['contacts.upsert']) {
          const payload = events['contacts.upsert'];
          this.contactHandle['contacts.upsert'](payload);
        }

        if (events?.['contacts.update']) {
          const payload = events['contacts.update'];
          this.contactHandle['contacts.update'](payload);
        }

        if (events?.['call']) {
          const payload = events['call'];
          this.callHandler['call.upsert'](payload);
        }

        if (events?.['labels.association']) {
          const payload = events['labels.association'];
          this.onLabel['labels.association'](payload);
        }

        if (events?.['labels.edit']) {
          const payload = events['labels.edit'];
          this.onLabel['labels.edit'](payload);
        }
      }
    });
  }

  // Check if the number is br
  // Returns `jid` untouched unless this is a BR number needing the 9th-digit fix. The
  // `return jid` sits at the end, not in an `else`: the 13-digit regex also matches MX
  // (52) and AR (54) numbers, and with the early-out in an else branch those fell off
  // the end as `undefined`, so createJid built `undefined@s.whatsapp.net`.
  private formatBRNumber(jid: string): string {
    const regexp = new RegExp(/^(\d{2})(\d{2})\d{1}(\d{8})$/);
    if (regexp.test(jid)) {
      const match = regexp.exec(jid);
      if (match && match[1] === '55') {
        const joker = Number.parseInt(match[3][0]);
        const ddd = Number.parseInt(match[2]);
        if (joker < 7 || ddd < 31) {
          return match[0];
        }
        return match[1] + match[2] + match[3];
      }
    }
    return jid;
  }

  private createJid(number: string): string {
    // `-` must be in the character class: legacy group ids are `creator-timestamp@g.us`
    // (pre-2021 groups), and \w excludes `-`. Without it those ids miss this
    // already-a-JID guard, fall through to the `includes('-')` branch below and come
    // back double-suffixed (`...@g.us@g.us`), which every downstream WhatsApp query
    // then fails on. Dots are escaped so the servers match literally.
    const regexp = new RegExp(
      /^[\w-]+@(s\.whatsapp\.net|g\.us|lid|broadcast|newsletter)$/i,
    );
    if (regexp.test(number)) {
      return number;
    }

    const formattedBRNumber = this.formatBRNumber(number);
    if (formattedBRNumber !== number) {
      return `${formattedBRNumber}@s.whatsapp.net`;
    }

    // No rewrite for Mexico (52) or Argentina (54): WhatsApp itself matches 52 / 521 and
    // 54 / 549 forms of a number to its real id. The old rule here was a copy of the BR one
    // and dropped a digit, so 5219997474943 became 5297474943, which isn't on WhatsApp.
    if (number.includes('-')) {
      return `${number}@g.us`;
    }

    return `${number}@s.whatsapp.net`;
  }

  public async profilePicture(number: string) {
    const jid = this.createJid(number);
    try {
      return {
        wuid: jid,
        profilePictureUrl: await this.client.profilePictureUrl(jid, 'image'),
      };
    } catch (error) {
      return {
        wuid: jid,
        profilePictureUrl: null,
      };
    }
  }

  /**
   * Someone's WhatsApp profile as their contact info shows it: their About, and for a business
   * account its category, description, website, email and address. Each part null when hidden.
   */
  public async profile(number: string) {
    const jid = this.createJid(number);
    const status = await this.client
      .fetchStatus(jid)
      .then((r: any) => {
        const s = Array.isArray(r) ? r[0]?.status : r;
        const at = s?.setAt ? new Date(s.setAt) : null;
        // A hidden About comes back empty and dated 1970.
        return { about: typeof s?.status === 'string' && s.status.trim() ? s.status : null, setAt: at && at.getTime() > 0 ? at : null };
      })
      .catch(() => ({ about: null, setAt: null }));
    const business = await this.client
      .getBusinessProfile(jid)
      .then((b: any) =>
        b
          ? {
              category: b.category ?? null,
              description: b.description ?? null,
              website: Array.isArray(b.website) ? b.website.filter(Boolean) : b.website ? [b.website] : [],
              email: b.email ?? null,
              address: b.address ?? null,
            }
          : null,
      )
      .catch(() => null);
    return { wuid: jid, ...status, business };
  }

  public async updatePresence(data: UpdatePresenceDto) {
    const jid = this.createJid(data.number);
    const isWA = (await this.whatsappNumber({ numbers: [jid] }))[0];
    if (!isWA.exists && !isJidGroup(isWA.jid)) {
      throw new BadRequestException(isWA);
    }

    const recipient = isJidGroup(jid) ? jid : isWA.jid;

    if (isJidGroup(recipient)) {
      try {
        await this.client.groupMetadata(recipient);
      } catch (error) {
        throw new BadRequestException('Group not found');
      }
    }

    await this.client.presenceSubscribe(recipient);
    await this.client.sendPresenceUpdate(data.presence, recipient);

    return { message: 'success' };
  }

  /** Frees the presence watcher's timers. Called on instance teardown. */
  public disposePresence() {
    this.presenceWatcher.dispose();
  }

  /**
   * True when a live trusted-contact token exists for `jid`.
   *
   * Without one WhatsApp ignores our presence subscribe, so this is the single
   * best predictor of whether an online trigger will actually fire for a
   * contact — worth surfacing rather than letting the message quietly fall
   * through to its backstop.
   */
  private async hasTrustToken(jid: string): Promise<boolean> {
    if (!this.client || isJidGroup(jid) || isJidNewsletter(jid)) {
      return false;
    }
    try {
      const getLIDForPN = (pn: string) =>
        this.client.signalRepository.lidMapping.getLIDForPN(pn);
      const storageJid = await resolveTcTokenJid(jid, getLIDForPN);
      const stored = await this.client.authState.keys.get('tctoken', [storageJid]);
      const entry = stored?.[storageJid] as
        | { token?: Uint8Array; timestamp?: string }
        | undefined;
      return !!entry?.token?.length && !isTcTokenExpired(entry?.timestamp);
    } catch {
      return false;
    }
  }

  /**
   * Makes sure we hold a trusted-contact token for `jid` before subscribing to
   * their presence.
   *
   * `presenceSubscribe` attaches a `tctoken` only when one is stored, and
   * WhatsApp quietly ignores a bare subscribe — which is why presence appears to
   * "only work after you message them": sending a 1:1 message is what issues the
   * token (see messages-send.js, `issuePrivacyTokens` after `sendNode`). The IQ
   * that does it is exposed on the socket, so we can issue one directly and get
   * the same effect without sending anything.
   *
   * Best-effort and self-throttling: a live token short-circuits, so the IQ goes
   * out roughly once per contact per token lifetime (~28 days), not per refresh.
   */
  private async ensureTrustToken(jid: string): Promise<void> {
    if (!this.client || isJidGroup(jid) || isJidNewsletter(jid)) {
      return;
    }

    try {
      const getLIDForPN = (pn: string) =>
        this.client.signalRepository.lidMapping.getLIDForPN(pn);
      const storageJid = await resolveTcTokenJid(jid, getLIDForPN);

      const existing = await this.client.authState.keys.get('tctoken', [storageJid]);
      // Baileys stores the issue time as a string; isTcTokenExpired coerces it.
      const entry = existing?.[storageJid] as
        | { token?: Uint8Array; timestamp?: string }
        | undefined;
      if (entry?.token?.length && !isTcTokenExpired(entry?.timestamp)) {
        return;
      }

      const getPNForLID = (lid: string) =>
        this.client.signalRepository.lidMapping.getPNForLID(lid);
      const issueJid = await resolveIssuanceJid(
        jid,
        (this.client as any).serverProps?.lidTrustedTokenIssueToLid,
        getLIDForPN,
        getPNForLID,
      );

      const result = await this.withLookupDeadline(
        this.client.issuePrivacyTokens([issueJid]),
        `issuePrivacyTokens(${issueJid})`,
      );
      await storeTcTokensFromIqResult({
        result,
        fallbackJid: storageJid,
        keys: this.client.authState.keys,
        getLIDForPN,
      });
      this.logger.info(`issued trusted-contact token for ${storageJid}`);
    } catch (error) {
      // Presence still works for contacts that already trust us; a failure here
      // only leaves this one contact on the pre-existing behaviour.
      this.logger.warn(
        `trusted-contact token issuance failed for ${jid}: ${error?.message ?? error}`,
      );
    }
  }

  private assertConnected() {
    if (!this.client || this.stateConnection.state !== 'open') {
      throw new BadRequestException(
        'Instance is not connected - presence requires a live socket',
      );
    }
  }

  /**
   * Every jid a contact's presence can arrive under, primary first.
   *
   * WhatsApp addresses a contact by phone-number jid *or* by LID, and a
   * `<presence>` node carries whichever it pleases — observed in the wild:
   * subscribe by phone-number jid, updates arrive from the LID. Watching a
   * single jid therefore misses them silently, so both are always resolved and
   * indexed together.
   */
  private async presenceJids(number: string): Promise<string[]> {
    const jid = this.createJid(number);
    if (isJidGroup(jid) || isJidNewsletter(jid)) {
      return [jid];
    }
    if (isLidUser(jid)) {
      return [jid];
    }

    const resolved = await this.resolveRecipient(jid);
    const jids = new Set<string>([resolved, jid]);

    try {
      // Bounded: this is a USync round-trip, and both callers (a lookup and the
      // backend's watch registration) are request-path.
      const lid = (
        await this.withLookupDeadline(this.getLid(resolved), `getLid(${resolved})`)
      )[0]?.lid;
      if (lid) {
        jids.add(lid);
      }
    } catch (error) {
      // Presence still works on whichever jid WhatsApp happens to use; a missing
      // LID only narrows coverage, so this must not fail the request.
      this.logger.warn(`lid lookup failed for ${resolved}: ${error?.message ?? error}`);
    }

    return [...jids];
  }

  /**
   * @param stale the snapshot is older than PRESENCE_FRESH_MS — it still carries
   * a usable `lastSeen`, but `online` is reported as unknown rather than as the
   * last value heard, which may be minutes out of date.
   */
  private presenceResponse(
    jid: string,
    number: string,
    snapshot?: PresenceSnapshot,
    stale = false,
  ) {
    if (!snapshot) {
      return {
        number,
        jid,
        known: false,
        stale: false,
        online: null,
        lastKnownPresence: null,
        lastSeen: null,
        lastSeenIso: null,
        lastSeenHidden: null,
        source: null,
        viaJid: null,
        updatedAt: null,
      };
    }

    return {
      number,
      jid,
      known: true,
      stale,
      online: stale ? null : snapshot.online,
      lastKnownPresence: stale ? null : snapshot.lastKnownPresence,
      lastSeen: snapshot.lastSeen,
      lastSeenIso: snapshot.lastSeen ? new Date(snapshot.lastSeen * 1000).toISOString() : null,
      // True when WhatsApp answered `last="deny"`: the contact hides last seen,
      // or our own privacy setting revokes the right to see it (it is reciprocal).
      lastSeenHidden: snapshot.lastSeenHidden,
      // 'direct' or 'group' — which channel last carried a signal for this
      // contact. Kept even when stale: it describes where the reading came
      // from, which stays true however old the reading is.
      source: snapshot.source,
      viaJid: snapshot.viaJid ?? null,
      groupOnlineCount: snapshot.groupOnlineCount ?? undefined,
      updatedAt: new Date(snapshot.updatedAt).toISOString(),
    };
  }

  /**
   * Last-seen / online lookup. WhatsApp has no request-response form for this,
   * so a cache miss becomes "subscribe and wait for the first push"; silence
   * within `waitMs` yields `known: false` rather than an error, because a
   * contact who hides both last-seen and online status never answers.
   */
  public async fetchPresence(data: { number: string; waitMs?: number }) {
    this.assertConnected();
    const jids = await this.presenceJids(data.number);
    const waitMs = Math.min(Math.max(data.waitMs ?? 3000, 0), 15000);

    const cached = this.presenceWatcher.getSnapshot(...jids);
    if (cached && this.presenceWatcher.isFresh(cached)) {
      return this.presenceResponse(jids[0], data.number, cached);
    }

    // Stale (or absent): WhatsApp stops pushing once the subscription lapses, so
    // the last thing we heard must not be served as the contact's state now.
    const fresh = await this.presenceWatcher.requestSnapshot(jids, waitMs);
    if (fresh) {
      return this.presenceResponse(jids[0], data.number, fresh);
    }

    // Nothing new arrived. Report what we have, explicitly marked stale, rather
    // than either inventing a state or discarding a usable lastSeen.
    return this.presenceResponse(jids[0], data.number, cached ?? undefined, !!cached);
  }

  /**
   * Who is typing or recording in a group right now, for a chat someone has
   * open. Each call keeps the group subscribed (see PresenceWatcher.touchGroup),
   * so the first answer after opening is usually empty and later ones fill in.
   * Members arrive keyed by LID; their phone number is added when known. Our
   * own number is left out.
   */
  public async fetchGroupPresence(data: { number: string }) {
    this.assertConnected();
    const groupJid = this.createJid(data.number);
    if (!isJidGroup(groupJid)) {
      throw new BadRequestException('Not a group jid');
    }
    await this.presenceWatcher.touchGroup(groupJid);

    const own = new Set(
      [this.client.user?.id, this.client.user?.lid]
        .filter(Boolean)
        .map((jid) => jidNormalizedUser(jid)),
    );
    const members = [];
    for (const snapshot of this.presenceWatcher.groupActivity(groupJid)) {
      const jid = jidNormalizedUser(snapshot.jid);
      if (own.has(jid)) continue;
      const pn = isLidUser(jid) ? await Promise.resolve(this.lidToPn(jid)).catch(() => null) : jid;
      if (pn && own.has(jidNormalizedUser(pn))) continue;
      members.push({
        jid,
        lid: isLidUser(jid) ? jid : null,
        phone: pn ? jidNormalizedUser(pn).split('@')[0] : null,
        presence: snapshot.lastKnownPresence,
        updatedAt: new Date(snapshot.updatedAt).toISOString(),
      });
    }
    return { groupJid, members };
  }

  /**
   * Registers a one-shot watch that emits `presence.online` the moment the
   * contact is next seen online. Idempotent on `watchId`, so the owner of the
   * pending action can re-register on a cadence and survive a restart on either
   * side without duplicating the trigger.
   */
  public async watchPresence(data: {
    number: string;
    watchId: string;
    ttlSeconds?: number;
    fireIfAlreadyOnline?: boolean;
    /** Fire only on a typing signal — see PresenceWatch.requireTyping. */
    requireTyping?: boolean;
    /**
     * ms epoch before which the watch must not fire — see PresenceWatch.notBefore.
     * Registered ahead of the window on purpose, so the subscription is already
     * warm when it opens.
     */
    notBefore?: number;
  }) {
    this.assertConnected();
    const jids = await this.presenceJids(data.number);
    const jid = jids[0];
    if (isJidGroup(jid) || isJidNewsletter(jid)) {
      // Groups report an online *count*, never a per-member transition, and
      // channels have no presence at all — there is nothing to trigger on.
      throw new BadRequestException('Presence watches are only supported for individual contacts');
    }
    // 24h default; 7d ceiling so a caller-chosen fallback further out still keeps
    // its watch alive. A watch is a live subscription, not storage, so it is
    // never allowed to outlive the longest fallback the backend will accept.
    const ttlSeconds = Math.min(Math.max(data.ttlSeconds ?? 86400, 60), 7 * 86400);

    // A window that opens after the watch has already expired can never fire, so
    // it is a caller mistake rather than something to silently accept. A window
    // in the past is not — a re-registration of an already-open window is the
    // normal steady state — so it is simply dropped.
    const expiresAt = Date.now() + ttlSeconds * 1000;
    if (typeof data.notBefore === 'number' && data.notBefore >= expiresAt) {
      throw new BadRequestException('notBefore is after the watch expires — the trigger could never fire');
    }
    const notBefore =
      typeof data.notBefore === 'number' && data.notBefore > Date.now() ? data.notBefore : undefined;

    // Issue the trusted-contact token now rather than waiting for the throttled
    // subscribe queue, so the answer below reflects this watch's real chances.
    await this.ensureTrustToken(jid);
    const trusted = await this.hasTrustToken(jid);

    // Ask WhatsApp about the contact before answering, so the caller learns up
    // front whether this trigger can realistically fire.
    //
    // Presence is mutual-trust gated: for a contact who has never messaged us,
    // WhatsApp simply never answers, and their `available` broadcast does not
    // reach us either. Only a chat-state they aim at us gets through. Nothing
    // client-side changes that, so the honest move is to say so rather than let
    // the message sit until its backstop.
    const known =
      this.presenceWatcher.getSnapshot(...jids) ??
      (await this.presenceWatcher.requestSnapshot(jids, 4000));
    // A reply of any kind — including a plain "unavailable" — proves WhatsApp is
    // willing to talk to us about this contact. Absent one, fall back to the
    // trusted-contact token rather than to "no".
    //
    // Silence is not evidence: WhatsApp sends nothing at all for a contact who
    // is simply offline with last-seen withheld, which is most contacts most of
    // the time. Worse, the snapshot cache is dropped once a contact's last watch
    // fires, so a watch registered moments after a delivery found nothing and
    // reported "not readable" about a contact that had *just* fired. In
    // production one contact produced [false,false,false,true,true,false,true,
    // false] across eight registrations while its token never changed.
    //
    // The token is the stable, structural answer: WhatsApp mints it from mutual
    // history, and it is what allows a presence subscribe to be honoured at all.
    //
    // This deliberately does NOT key off lastSeenHidden. Last-seen and online
    // are separate privacy settings, and hiding the former while broadcasting
    // the latter is an ordinary configuration whose triggers fire in seconds.
    const presenceReadable = known ? true : trusted;

    const { watch, firedImmediately } = this.presenceWatcher.watch({
      watchId: data.watchId,
      jid,
      jids,
      number: data.number,
      ttlSeconds,
      fireIfAlreadyOnline: data.fireIfAlreadyOnline,
      requireTyping: data.requireTyping,
      notBefore,
    });

    return {
      watchId: watch.watchId,
      number: watch.number,
      jid: watch.jid,
      expiresAt: new Date(watch.expiresAt).toISOString(),
      /**
       * When this watch starts listening. Null means immediately. Until then the
       * contact coming online is ignored — the subscription is held open so the
       * trigger is ready the instant the window opens.
       */
      notBefore: watch.notBefore ? new Date(watch.notBefore).toISOString() : null,
      // The watch already fired (contact was online): the webhook has been sent
      // and no watch remains registered.
      firedImmediately,
      jids: watch.jids,
      /**
       * False means WhatsApp is unlikely to push presence for this contact, so
       * the trigger probably will not fire and the message will go out at its
       * backstop instead. Surfaced so the product can say so up front rather
       * than leaving it a silent surprise.
       */
      trustedContact: trusted,
      /**
       * Whether WhatsApp is likely to tell us about this contact's presence.
       *
       * - `true`  — either it answered just now, or we hold a trusted-contact
       *             token for them (mutual history). Includes contacts who
       *             withhold last-seen: that is a separate privacy setting and
       *             does not stop online status reaching us.
       * - `false` — no answer *and* no token, so WhatsApp is unlikely to report
       *             on them at all. The watch stays armed and still fires if
       *             they type to us or in a group we share, but expect the
       *             backstop instead.
       *
       * Stable per contact by design — it is a property of the relationship,
       * not of whether a snapshot happened to be cached at this instant.
       */
      presenceReadable,
      presence: this.presenceResponse(jid, data.number, this.presenceWatcher.getSnapshot(...jids)),
    };
  }

  public async unwatchPresence(data: { watchId?: string; number?: string }) {
    if (data.watchId) {
      return { removed: this.presenceWatcher.unwatch(data.watchId) ? [data.watchId] : [] };
    }
    if (!data.number) {
      throw new BadRequestException('Provide watchId or number');
    }
    const jids = await this.presenceJids(data.number);
    return { removed: this.presenceWatcher.unwatchJid(...jids) };
  }

  /**
   * The instance's own privacy settings, straight from WhatsApp (`force` skips
   * the local cache).
   *
   * Diagnostic for presence: last-seen visibility is **reciprocal** — an account
   * whose own `last`/`online` is restricted loses the right to read anyone
   * else's, and every lookup comes back `lastSeenHidden: true` no matter what
   * the contact allows. Changing it in the app does not always reach a live
   * socket, so this reads the server's current view rather than assuming.
   */
  public async fetchPrivacySettings(force = true) {
    this.assertConnected();
    const settings = await this.client.fetchPrivacySettings(force);
    return {
      settings,
      // 'all' | 'contacts' | 'contact_blacklist' | 'none'. Anything but 'all'
      // narrows whose last seen this instance can read; 'none' blocks it entirely.
      canReadOthersLastSeen: settings?.last_seen !== 'none',
      canBeSeenOnline: settings?.online !== 'match_last_seen' || settings?.last_seen !== 'none',
    };
  }

  /**
   * @param withTrust resolve each watch's trusted-contact state. Off by default
   * because it reads the key store per watch; the diagnostic value is worth the
   * cost only when you are asking why a trigger has not fired.
   */
  public async findPresenceWatches(withTrust = false) {
    const watches = this.presenceWatcher.listWatches();
    const trust = new Map<string, boolean>();
    if (withTrust) {
      for (const watch of watches) {
        trust.set(watch.watchId, await this.hasTrustToken(watch.jid));
      }
    }
    return watches.map((watch) => ({
      watchId: watch.watchId,
      number: watch.number,
      jid: watch.jid,
      createdAt: new Date(watch.createdAt).toISOString(),
      expiresAt: new Date(watch.expiresAt).toISOString(),
      jids: watch.jids,
      fireIfAlreadyOnline: watch.fireIfAlreadyOnline,
      requireTyping: watch.requireTyping,
      ...(withTrust ? { trustedContact: trust.get(watch.watchId) === true } : {}),
      presence: (() => {
        // Same staleness rule the lookup applies, so the two never disagree
        // about whether a contact is currently online.
        const snapshot = this.presenceWatcher.getSnapshot(...watch.jids);
        return this.presenceResponse(
          watch.jid,
          watch.number,
          snapshot,
          !!snapshot && !this.presenceWatcher.isFresh(snapshot),
        );
      })(),
    }));
  }

  private async sendMessageWithTyping<T = proto.IMessage>(
    number: string,
    message: T,
    options?: Options,
    /**
     * Channel media this service uploaded itself (see newsletterSticker): `message` is the
     * finished proto, posted the way WhatsApp's own clients post channel media — stanza
     * type "media" carrying the upload's handle as media_id, and the media type on the
     * plaintext node. Baileys' own channel send does neither.
     */
    newsletterMedia?: { handle: string; mediatype: string },
  ) {
    let quoted: PrismType.Message = options?.quotedMessage;
    if (options?.quotedMessageId) {
      if (!this.databaseOptions?.DB_OPTIONS?.NEW_MESSAGE) {
        throw new BadRequestException(
          'The DATABASE_SAVE_DATA_NEW_MESSAGE environment variable is disabled',
        );
      }

      quoted = await this.repository.message.findUnique({
        where: { id: options.quotedMessageId },
      });

      if (!quoted) {
        throw new BadRequestException('Quoted message not found');
      }
    }

    const jid = this.createJid(number);
    // Was whatsappNumber(), which also ran a getLid() USync whose result this
    // path never read — a second 60s-bounded round-trip for nothing. resolveRecipient
    // does the existence leg only, bounded and cached.
    const recipient = await this.resolveRecipient(jid);

    // A group's addressing mode decides which jid form its poll votes are encrypted with.
    let groupAddressing: string | undefined;
    if (isJidGroup(recipient)) {
      try {
        groupAddressing = (await this.client.groupMetadata(recipient))?.addressingMode;
      } catch (error) {
        throw new BadRequestException('Group not found');
      }
    }

    try {
      if (options?.delay) {
        await this.client.presenceSubscribe(recipient);
        await this.client.sendPresenceUpdate(options?.presence ?? 'composing', jid);
        await delay(options.delay);
        await this.client.sendPresenceUpdate('paused', recipient);
      }

      const messageSent: Partial<PrismType.Message> = await (async () => {
        let q: WAMessage;
        if (quoted) {
          if (quoted.messageType === 'conversation') {
            quoted.messageType = 'extendedTextMessage';
          }

          q = {
            key: {
              id: quoted.keyId,
              fromMe: quoted.keyFromMe,
              remoteJid: quoted.keyRemoteJid,
            },
            message: {
              [quoted.messageType]: {
                contextInfo: {},
                ...(quoted.content as any),
              },
            },
            messageTimestamp: quoted.messageTimestamp,
          };

          q.message = proto.Message.decode(proto.Message.encode(q.message).finish());
        }

        let m: proto.IWebMessageInfo;

        const messageId = options?.messageId || ulid(Date.now());

        // Pre-built poll/quiz protos (pollCreationMessage*) must NOT go through
        // client.sendMessage: that path expects high-level `{ poll }` content and
        // treats a raw proto as media (prepareWAMessageMedia -> 'Invalid media type').
        // Route them through generateWAMessageFromContent + relayMessage below, which
        // accepts the raw proto and, for newsletters, encodes the plaintext stanza.
        const isPollProto =
          message?.['pollCreationMessage'] ||
          message?.['pollCreationMessageV2'] ||
          message?.['pollCreationMessageV3'];

        if (newsletterMedia && isJidNewsletter(recipient)) {
          m = generateWAMessageFromContent(recipient, message as proto.IMessage, {
            timestamp: new Date(),
            userJid: this.instance.ownerJid,
            messageId,
          });
          await (this.client as any).sendNode({
            tag: 'message',
            attrs: { to: recipient, id: messageId, type: 'media', media_id: newsletterMedia.handle },
            content: [
              {
                tag: 'plaintext',
                attrs: { mediatype: newsletterMedia.mediatype },
                content: encodeNewsletterMessage(m.message),
              },
            ],
          });
          m.key = { id: messageId, remoteJid: jid, fromMe: true };
        } else if (!isPollProto && (message?.['react'] || message?.['edit'] || message?.['text'] || message?.['poll'] || message?.['forward'] || isJidNewsletter(recipient))) {
          // Newsletters: client.sendMessage internally calls prepareWAMessageMedia with the
          // newsletter JID, which uses the correct unencrypted upload path for newsletters.
          // relayMessage() skips this and sends the pre-built proto which WhatsApp rejects for media.
          m = await this.client.sendMessage(recipient, message as AnyMessageContent, {
            quoted: q,
            messageId,
          });
          if (isJidNewsletter(recipient)) {
            const imgMsg = m?.message?.['imageMessage'];
            this.logger.info(`[newsletter-media] sendMessage returned keyId=${m?.key?.id} msgType=${Object.keys(m?.message || {}).join(',')} imgUrl=${imgMsg?.url} imgDirectPath=${imgMsg?.directPath} thumbDirectPath=${imgMsg?.thumbnailDirectPath}`);
          }
        } else {
          m = generateWAMessageFromContent(recipient, message, {
            timestamp: new Date(),
            userJid: this.instance.ownerJid,
            messageId,
            quoted: q,
          });

          // Polls and events need a meta node in the wire stanza.
          // client.sendMessage adds these automatically; we must inject them manually
          // when building proto directly and calling relayMessage.
          const additionalNodes = isPollProto
            ? [{ tag: 'meta' as const, attrs: { polltype: 'creation' }, content: undefined }]
            : message?.['eventMessage']
              ? [{ tag: 'meta' as const, attrs: { event_type: 'creation' }, content: undefined }]
              : undefined;

          const id = await this.client.relayMessage(recipient, m.message, {
            messageId,
            additionalNodes,
          });

          m.key = {
            id: id,
            remoteJid: jid,
            participant: isLidUser(jid) ? jid : undefined,
            fromMe: true,
          };

          for (const [key, value] of Object.entries(m)) {
            if (!value || (isArray(value) && value.length) === 0) {
              delete m[key];
            }
          }
        }

        let timestamp = m?.messageTimestamp;

        if (
          timestamp &&
          typeof timestamp === 'object' &&
          typeof timestamp.toNumber === 'function'
        ) {
          timestamp = timestamp.toNumber();
        } else if (
          timestamp &&
          typeof timestamp === 'object' &&
          'low' in timestamp &&
          'high' in timestamp
        ) {
          timestamp = Number(timestamp.low) || 0;
        } else if (typeof timestamp !== 'number') {
          timestamp = 0;
        }

        const content = JSON.parse(JSON.stringify(m.message[getContentType(m.message)]));
        // A poll keeps its secret so its votes can be read, and cast from here, later; an event
        // so it can be edited or cancelled from here.
        const sentType = getContentType(m.message);
        const pollSecret =
          (isPollType(sentType) || isEventType(sentType)) && pollSecretOf(m.message);
        if (pollSecret) {
          content[POLL_SECRET_KEY] = pollSecret;
          content[POLL_ADDRESSING_KEY] =
            isLidUser(recipient) || groupAddressing === 'lid' ? 'lid' : 'pn';
        } else if (EDITED_FIELD[sentType] && content && typeof content === 'object' && messageSecretOf(m)) {
          // So an edit made on the phone later can be read.
          content[POLL_SECRET_KEY] = messageSecretOf(m);
        }

        return {
          keyId: m.key.id,
          keyFromMe: m.key.fromMe,
          keyRemoteJid: m.key?.remoteJid || m.key?.['lid'],
          keyParticipant: m?.participant,
          pushName: m?.pushName,
          messageType: getContentType(m.message),
          content: content as PrismType.Prisma.JsonValue,
          messageTimestamp: timestamp,
          instanceId: this.instance.id,
          device: 'web',
          isGroup: isJidGroup(m.key.remoteJid),
        };
      })();
      if (await this.keepsMessages()) {
        const id = await this.saveMessage(messageSent as PrismType.Message);
        if (id) messageSent.id = id;
      }
      messageSent.content = withoutPollSecret(messageSent.content);

      messageSent['externalAttributes'] = options?.externalAttributes;

      this.ws.send(this.instance.name, 'send.message', messageSent);
      this.ws.send(this.instance.name, 'messages.upsert', messageSent);

      this.sendDataWebhook('sendMessage', messageSent).catch((error) =>
        this.logger.error(error),
      );
      this.sendDataWebhook('messagesUpsert', messageSent).catch((error) =>
        this.logger.error(error),
      );

      return messageSent;
    } catch (error) {
      this.logger.error(error);
      throw new BadRequestException(error.toString());
    }
  }

  // Instance Controller
  public getInstance() {
    const i: Partial<Instance> & { status: InstanceStateConnection } = {
      ...this.instance,
      status: this.stateConnection,
    };
    return i;
  }

  // Send Message Controller
  public async textMessage(data: SendTextDto) {
    let mentions: string[] | undefined;
    if (data.textMessage.mentionAll) {
      const groupId = this.createJid(data.number);
      const meta = await this.client.groupMetadata(groupId);
      // WhatsApp's mentionedJid requires @s.whatsapp.net format — use phoneNumber for LID groups
      mentions = meta.participants.map((p) => p.phoneNumber ?? p.id);
    } else {
      mentions = data.textMessage.mentions?.map((m) => this.createJid(m));
    }
    return await this.sendMessageWithTyping<AnyMessageContent>(
      data.number,
      {
        text: data.textMessage.text,
        mentions,
        linkPreview: await this.linkPreviewFor(data.textMessage.text, data.number.includes('@newsletter')),
      },
      data?.options,
    );
  }

  /**
   * The card under the first link in a text message, as WhatsApp's own app adds it (the sender
   * builds it; the receiver's phone never does). A YouTube link is read from YouTube's oEmbed API,
   * since its page answers servers with a bot check; any other page through Baileys' getUrlInfo.
   * undefined: no link. null: no card (the page failed, or came back as a bot check or an empty
   * page): the text still goes, as a plain link, rather than a broken card.
   */
  private async linkPreviewFor(
    text: string | undefined,
    toChannel = false,
  ): Promise<WAUrlInfo | null | undefined> {
    const link = firstLinkIn(text);
    if (!link) return undefined;
    // Never holds the send up for long: past this, it goes as a plain link.
    const LIMIT_MS = 8000;
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        this.buildLinkPreview(link, toChannel),
        new Promise<null>((resolve) => {
          timer = setTimeout(() => resolve(null), LIMIT_MS);
        }),
      ]);
    } catch (error) {
      // The site only, never the whole link (it may carry a token).
      let site = 'link';
      try {
        site = new URL(link).hostname;
      } catch {
        // keep "link"
      }
      this.logger.warn(`No link preview for ${site}: ${error?.message ?? error}`);
      return null;
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * See linkPreviewFor. A channel post gets the small picture only: the large one is uploaded
   * encrypted, as a chat needs it, which a channel's followers can't show.
   */
  private async buildLinkPreview(link: string, toChannel: boolean): Promise<WAUrlInfo | null> {
    const upload = toChannel ? undefined : this.client.waUploadToServer;
    const youtubeId = link.match(
      /(?:youtube\.com\/(?:watch\?(?:[^#\s]*&)?v=|shorts\/|live\/|embed\/)|youtu\.be\/)([\w-]{11})/i,
    )?.[1];
    if (youtubeId) {
      const watchUrl = `https://www.youtube.com/watch?v=${youtubeId}`;
      const { data: video } = await axios.get('https://www.youtube.com/oembed', {
        params: { url: watchUrl, format: 'json' },
        timeout: 3000,
      });
      if (!video?.title) return null;
      const info: WAUrlInfo = {
        'canonical-url': watchUrl,
        'matched-text': link,
        title: video.title,
        description: video.author_name,
        originalThumbnailUrl: video.thumbnail_url,
      };
      if (video.thumbnail_url) {
        if (upload) {
          const { imageMessage } = await prepareWAMessageMedia(
            { image: { url: video.thumbnail_url } },
            { upload, mediaTypeOverride: 'thumbnail-link', options: { signal: AbortSignal.timeout(3000) } },
          );
          info.jpegThumbnail = imageMessage?.jpegThumbnail ? Buffer.from(imageMessage.jpegThumbnail) : undefined;
          info.highQualityThumbnail = imageMessage || undefined;
        } else {
          const { data: image } = await axios.get(video.thumbnail_url, { responseType: 'arraybuffer', timeout: 3000 });
          info.jpegThumbnail = (await extractImageThumb(Buffer.from(image), 192)).buffer;
        }
      }
      return info;
    }
    const info = await getUrlInfo(link, {
      thumbnailWidth: 192,
      fetchOpts: { timeout: 3000 },
      uploadImage: upload,
    });
    if (!info?.title) return null;
    // A bot check (Google's "sorry" page) or a page with nothing to show but its own address.
    const canonical = info['canonical-url'] ?? '';
    if (/^https?:\/\/(www\.)?google\.[^/]+\/sorry\//i.test(canonical)) return null;
    if (info.title === link && !info.jpegThumbnail && !info.description) return null;
    return info;
  }

  private async generateVideoThumbnailFromStream<T = string>(
    video: T,
    timeInSeconds = '0',
  ): Promise<Buffer> {
    return new Promise((resolve, reject) => {
      const thumbnailStream = new PassThrough();
      const chunks = [];

      let input: PassThrough | T = video;

      if (Buffer.isBuffer(video)) {
        input = new PassThrough();
        input.end(video);
      }

      ffmpeg(input as any)
        .inputOptions(['-ss', timeInSeconds])
        .outputOptions('-frames:v 1')
        .outputFormat('image2pipe')
        .on('start', () => {
          thumbnailStream.on('data', (chunk) => chunks.push(chunk));
        })
        .on('error', (err) => {
          reject(new Error(`Error generating thumbnail: ${err.message}`));
        })
        .on('end', () => {
          resolve(Buffer.concat(chunks));
        })
        .pipe(thumbnailStream, { end: true });
    });
  }

  private async convertAudioToWH(
    inputPath: string,
    format: { input?: string; to?: string } = { input: 'mp3', to: 'aac' },
  ) {
    return new Promise<Buffer>((resolve, reject) => {
      if (!existsSync(inputPath)) {
        reject(new Error(`Input file not found: ${inputPath}`));
        return;
      }

      try {
        accessSync(inputPath, constants.R_OK);
      } catch (error) {
        reject(new Error(`No read permissions for file: ${inputPath}`));
        return;
      }

      const chunks: Buffer[] = [];
      const audioStream = new PassThrough();
      const normalizedPath = normalize(inputPath);

      const inputFormat = ['mpga', 'bin'].includes(format?.input)
        ? 'mp3'
        : format.input === 'oga'
          ? 'ogg'
          : format.input;
      const audioCodec = format.to === 'ogg' ? 'libvorbis' : 'aac';
      const outputFormat = format.to === 'ogg' ? 'ogg' : 'adts';

      const command = ffmpeg(normalizedPath)
        .inputFormat(inputFormat)
        .audioCodec(audioCodec)
        .outputFormat(outputFormat);

      command
        .on('start', (commandLine) => {
          console.log('FFmpeg started with command:', commandLine);
          audioStream.on('data', (chunk) => chunks.push(chunk));
        })
        .on('error', (err, stdout, stderr) => {
          console.error('FFmpeg error:', err.message);
          console.error('FFmpeg stderr:', stderr);

          ffmpeg(normalizedPath)
            .inputFormat(inputFormat)
            .outputFormat('wav')
            .on('end', () => {
              console.log('Converted to WAV, retrying final conversion...');
              const intermediatePath = normalizedPath.replace(/\.[^/.]+$/, '.wav');
              const secondCommand = ffmpeg(intermediatePath)
                .audioCodec(audioCodec)
                .outputFormat(outputFormat);

              secondCommand
                .on('error', (err2, stdout2, stderr2) => {
                  console.error('Second FFmpeg error:', err2.message);
                  reject(
                    new Error(
                      `Final conversion failed: ${err2.message}\nFFmpeg stderr: ${stderr2}`,
                    ),
                  );
                })
                .on('end', () => {
                  console.log('Final conversion to target format successful');
                  resolve(Buffer.concat(chunks));
                })
                .pipe(audioStream, { end: true });
            })
            .on('error', (err1) =>
              reject(new Error(`WAV conversion failed: ${err1.message}`)),
            )
            .pipe(audioStream, { end: true });
        })
        .on('end', () => {
          console.log('FFmpeg processing finished');
          resolve(Buffer.concat(chunks));
        })
        .pipe(audioStream, { end: true });
    });
  }

  /**
   * GET media with a bounded timeout and retries on transient transport failures.
   *
   * Retries only what a second attempt can actually fix: connection-level errors
   * (no HTTP response at all — ECONNRESET / socket hang up / ETIMEDOUT /
   * ECONNREFUSED), 429, and 5xx. A 404 or 403 is a real, final answer about the
   * object, so it is thrown immediately instead of burning the caller's budget
   * three times over.
   */
  private async downloadMedia(url: string) {
    let lastError: unknown;

    for (let attempt = 1; attempt <= MEDIA_DOWNLOAD_RETRIES; attempt++) {
      try {
        return await axios.get(url, {
          responseType: 'arraybuffer',
          timeout: MEDIA_DOWNLOAD_TIMEOUT_MS,
          httpAgent: mediaHttpAgent,
          httpsAgent: mediaHttpsAgent,
        });
      } catch (error) {
        lastError = error;

        const axiosError = error as AxiosError;
        const status = axiosError?.response?.status;
        const retriable =
          !axiosError?.response || status === 429 || (status >= 500 && status < 600);

        if (!retriable || attempt === MEDIA_DOWNLOAD_RETRIES) {
          throw error;
        }

        this.logger.warn('media download failed, retrying', {
          url,
          attempt,
          of: MEDIA_DOWNLOAD_RETRIES,
          code: axiosError?.code,
          status: status ?? 'none',
          error: axiosError?.message,
        });

        await new Promise((resolve) => setTimeout(resolve, 500 * 2 ** (attempt - 1)));
      }
    }

    throw lastError;
  }

  /**
   * Any image as a WhatsApp sticker: WebP inside 512x512 on a transparent background, with
   * GIF / animated WebP frames kept. A WebP that is already 512x512 and small enough is sent
   * untouched, so pack stickers keep their own quality and sticker-pack details. WhatsApp
   * refuses stickers over about 100 KB (still) or 500 KB (moving), so quality steps down
   * until it fits.
   */
  private async toStickerWebp(input: Buffer): Promise<{ media: Buffer; animated: boolean }> {
    const meta = await sharp(input, { animated: true }).metadata();
    const animated = (meta.pages ?? 1) > 1;
    const limit = animated ? 500 * 1024 : 100 * 1024;
    const height = meta.pageHeight ?? meta.height;

    // WhatsApp's sticker spec: every frame at least 8 ms, the whole animation at most 10 s.
    // GIFs often say 0 ms, which browsers play as 100 ms, so do the same; then keep only the
    // frames that fit in 10 s.
    let delay: number[] | undefined;
    let pages = meta.pages ?? 1;
    if (animated) {
      delay = (meta.delay ?? []).slice(0, pages).map((d) => (d >= 8 ? d : 100));
      while (delay.length < pages) delay.push(100);
      let total = 0;
      const fit = delay.findIndex((d) => (total += d) > 10_000);
      if (fit > 0) {
        pages = fit;
        delay = delay.slice(0, fit);
      }
    }
    const withinSpec = !animated || (pages === meta.pages && delay.every((d, i) => d === meta.delay?.[i]));

    if (
      withinSpec &&
      meta.format === 'webp' &&
      meta.width === 512 &&
      height === 512 &&
      input.length <= limit
    ) {
      return { media: input, animated };
    }
    let out: Buffer;
    for (const quality of [80, 60, 40, 25]) {
      out = await sharp(input, animated ? { pages } : {})
        .resize(512, 512, { fit: 'contain', background: { r: 0, g: 0, b: 0, alpha: 0 } })
        .webp({ quality, effort: 4, ...(animated ? { delay, loop: 0 } : {}) })
        .toBuffer();
      if (out.length <= limit) break;
    }
    return { media: out, animated };
  }

  private async prepareMediaMessage(
    mediaMessage: MediaMessage & { mimetype?: string; convert?: boolean },
  ) {
    const uploadPath = join(ROOT_DIR, 'uploads');
    let fileName = join(uploadPath, mediaMessage?.fileName || '');

    try {
      let preview: Buffer;
      let media: Buffer;
      let mimetype = mediaMessage.mimetype;

      let ext = mediaMessage.extension;

      const isURL = /http(s?):\/\//.test(mediaMessage.media as string);

      if (isURL) {
        const response = await this.downloadMedia(mediaMessage.media as string);

        mimetype = response.headers['content-type'] as string;
        if (!ext) {
          ext = mime.extension(mimetype) as string;
        }

        if (!mediaMessage?.fileName) {
          fileName = join(uploadPath, ulid() + '.' + ext);
        }

        writeFileSync(fileName, Buffer.from(response.data));

        if (mediaMessage.mediatype === 'image') {
          preview = response.data;
        }
      }

      if (mediaMessage.mediatype === 'video') {
        try {
          preview = await this.generateVideoThumbnailFromStream(fileName);
        } catch (error) {
          preview = readFileSync(join(ROOT_DIR, 'public', 'images', 'video-cover.png'));
        }
      }

      // Uploads (sendMediaFile) arrive without a mimetype: go by the extension too, or an OGG voice
      // note is sent as a plain audio file, which WhatsApp accepts but never delivers.
      const isAccOrOgg = /aac|ogg|oga|opus/.test(mediaMessage?.mimetype || mimetype || ext || '');
      if (mediaMessage.convert && isAccOrOgg) {
        if (['ogg', 'oga'].includes(ext)) {
          media = readFileSync(fileName);
        } else {
          media = await this.convertAudioToWH(fileName, {
            input: ext,
            to: 'ogg',
          });
        }
      }

      if (!media) {
        media = readFileSync(fileName);
      }

      let stickerAnimated = false;
      // WhatsApp's own animated stickers (.was): a zip of a Lottie animation signed by WhatsApp.
      // They can only be passed on as they are, so they skip the WebP conversion.
      const stickerLottie =
        (mediaMessage.mediatype as string) === 'sticker' && media.subarray(0, 4).toString('binary') === 'PK\x03\x04';
      if ((mediaMessage.mediatype as string) === 'sticker' && !stickerLottie) {
        if (isHeicBuffer(media)) {
          throw new BadRequestException(
            `${HEIC_UNSUPPORTED_MESSAGE}: "${mediaLabel(mediaMessage?.fileName, mediaMessage?.media)}"`,
          );
        }
        ({ media, animated: stickerAnimated } = await this.toStickerWebp(media));
      }

      // Checked before prepareWAMessageMedia so an undeliverable image does not first
      // get encrypted and uploaded to WhatsApp's CDN just to fail on the thumbnail below.
      if (mediaMessage.mediatype === 'image' && isHeicBuffer(media)) {
        throw new BadRequestException(
          `${HEIC_UNSUPPORTED_MESSAGE}: "${mediaLabel(mediaMessage?.fileName, mediaMessage?.media)}"`,
        );
      }

      const prepareMedia = await prepareWAMessageMedia(
        { [mediaMessage.mediatype]: media } as any,
        { upload: this.client.waUploadToServer },
      );

      const mediaType = mediaMessage.mediatype + 'Message';

      if (mediaMessage.mediatype === 'document' && !mediaMessage.fileName) {
        const regex = new RegExp(/.*\/(.+?)\./);
        const arrayMatch = regex.exec(mediaMessage.media as string);
        mediaMessage.fileName = arrayMatch[1];
      }

      if (mediaMessage?.fileName) {
        mimetype = mime.lookup(mediaMessage.fileName) as string;
        if (mimetype === 'application/mp4') {
          mimetype = 'video/mp4';
        }
      }

      prepareMedia[mediaType].caption = mediaMessage?.caption;
      prepareMedia[mediaType].mimetype = mediaMessage?.mimetype || mimetype;
      prepareMedia[mediaType].fileName = mediaMessage.fileName;

      // Baileys never sets this; without it phones show only the first frame of a moving sticker.
      if (prepareMedia.stickerMessage) {
        prepareMedia.stickerMessage.isAnimated = stickerAnimated || stickerLottie;
        if (stickerLottie) {
          prepareMedia.stickerMessage.isLottie = true;
          prepareMedia.stickerMessage.mimetype = 'application/was';
        }
      }

      // Only an audio message can be a voice note (an .ogg sent as a document stays a document).
      if (isAccOrOgg && prepareMedia.audioMessage) {
        prepareMedia.audioMessage.ptt = true;
        // WhatsApp plays voice notes as Opus in OGG, and phones (iOS especially) go by this exact type.
        if (/ogg|opus/.test(prepareMedia.audioMessage.mimetype || '')) {
          prepareMedia.audioMessage.mimetype = 'audio/ogg; codecs=opus';
        }
        // The waveform phones and WhatsApp Web draw; without it they show a flat line.
        if (!prepareMedia.audioMessage.waveform) {
          const waveform = await voiceWaveform(media);
          if (waveform) prepareMedia.audioMessage.waveform = waveform;
        }
      }

      if (mediaMessage.mediatype === 'video') {
        prepareMedia[mediaType].jpegThumbnail = preview;
        prepareMedia[mediaType].gifPlayback = false;
      }

      if (mediaMessage.mediatype === 'image') {
        // Best-effort: prepareWAMessageMedia has already encrypted and uploaded the real
        // image, and this is only the 320x240 preview WhatsApp shows before it loads.
        // sharp still rejects valid images for its own reasons (pixel limits, unusual
        // colour spaces, truncated-but-renderable JPEGs); losing the preview must not
        // lose the message. Formats WhatsApp genuinely cannot render are rejected above.
        try {
          prepareMedia.imageMessage.jpegThumbnail = await sharp(preview || media)
            .resize(320, 240, { fit: 'contain' })
            .toFormat('jpeg', { quality: 80 })
            .toBuffer();
        } catch (error) {
          this.logger.warn(
            `prepareMediaMessage: thumbnail generation failed, sending without preview [${
              (error as Error)?.message
            }]`,
          );
        }
      }

      return generateWAMessageFromContent(
        '',
        { [mediaType]: { ...prepareMedia[mediaType] } },
        { userJid: this.instance.ownerJid },
      );
    } catch (error) {
      const axiosError = error as AxiosError;
      if (axiosError?.isAxiosError) {
        this.logger.error('prepareMediaMessage: media download failed', {
          url: mediaMessage?.media,
          code: axiosError?.code,
          status: axiosError?.response?.status,
          error: axiosError?.message,
        });

        // Network-level failures (ECONNRESET/ENOTFOUND/ETIMEDOUT...) have no `response`.
        // Buffer.from(undefined) used to throw TypeError [ERR_INVALID_ARG_TYPE] from inside
        // this catch, which escaped every handler and surfaced to callers as an opaque
        // 500 {"code":"ERR_INVALID_ARG_TYPE"} instead of the real download failure.
        // The caller (BE scheduler) only surfaces the first element of `message`, so the
        // axios code has to live in it — otherwise the alert says "download failed" with
        // no indication of whether it was DNS, a reset, or a timeout.
        if (!axiosError?.response) {
          throw new InternalServerErrorException(
            `Failed to download media after ${MEDIA_DOWNLOAD_RETRIES} attempt(s) [${
              axiosError?.code || 'NETWORK_ERROR'
            }: ${axiosError?.message}] from "${mediaMessage?.media}"`,
          );
        }

        const body = axiosError.response.data as any;
        let err: string;
        if (Buffer.isBuffer(body) || body instanceof ArrayBuffer || ArrayBuffer.isView(body)) {
          err = Buffer.from(body as any).toString('utf-8');
        } else if (typeof body === 'string') {
          err = body;
        } else {
          err = body ? JSON.stringify(body) : 'no response body';
        }

        throw new BadRequestException(
          `Failed to download media [HTTP ${axiosError.response.status}] from "${
            mediaMessage?.media
          }": ${err.slice(0, 300)}`,
        );
      }

      // The exception classes in ../../exceptions throw a plain { status, error, message }
      // payload out of their constructor rather than an Error subclass. One raised inside
      // the try above (the HEIC rejection) is already classified, and re-wrapping it here
      // would call toString() on a plain object — the caller would receive the literal
      // "[object Object]" in place of the reason. Anything reaching this point is not an
      // AxiosError, since that branch always throws.
      if (error && typeof error === 'object' && 'status' in error && 'error' in error) {
        throw error;
      }

      this.logger.error(error);

      throw new InternalServerErrorException(error?.toString() || error);
    } finally {
      if (existsSync(fileName)) {
        unlinkSync(fileName);
      }
    }
  }

  public async mediaMessage(data: SendMediaDto) {
    if (data.mediaMessage?.fileName) {
      data.mediaMessage.extension = data.mediaMessage.fileName.split('.').pop();
    }

    const jid = this.createJid(data.number);

    if (isJidNewsletter(jid)) {
      // For newsletters, pass raw media directly so client.sendMessage uses the
      // newsletter-specific unencrypted upload path in prepareWAMessageMedia.
      // prepareMediaMessage uses encrypted upload which newsletters reject.
      // Caller (BE) is responsible for sending JPEG images — WhatsApp newsletter only renders JPEG.
      // We supply jpegThumbnail since Baileys' newsletter branch skips thumbnail generation.
      const { mediatype, media, caption, fileName } = data.mediaMessage;
      let mediaContent: any = typeof media === 'string' ? { url: media } : media;
      let mimetype: string | undefined;
      let jpegThumbnail: Buffer | undefined;
      let width: number | undefined;
      let height: number | undefined;

      // Set inside the try below, acted on after it: the catch there deliberately swallows
      // everything to fall back to the original media, which for HEIC would mean quietly
      // publishing bytes no WhatsApp client can render.
      let heicSource = false;

      if (mediatype === 'image') {
        try {
          const isURL = typeof media === 'string' && /^https?:\/\//.test(media);
          const srcBuffer = isURL
            ? Buffer.from((await axios.get(media as string, { responseType: 'arraybuffer' })).data)
            : (media as Buffer);

          if (isHeicBuffer(srcBuffer)) {
            heicSource = true;
            throw new Error('heic');
          }

          // Convert main image to JPEG buffer — ensures uploaded bytes, fileSha256,
          // fileLength and mimetype all agree. Passing { url } risks a PNG/JPEG mismatch.
          const jpegBuffer = await sharp(srcBuffer).toFormat('jpeg', { quality: 100 }).toBuffer();
          const meta = await sharp(jpegBuffer).metadata();
          width = meta.width;
          height = meta.height;
          mimetype = 'image/jpeg';
          mediaContent = jpegBuffer;

          jpegThumbnail = await sharp(jpegBuffer)
            .resize(320, 240, { fit: 'contain' })
            .toFormat('jpeg', { quality: 80 })
            .toBuffer();

        } catch { /* fall back to original if anything fails */ }
      }

      if (heicSource) {
        throw new BadRequestException(`${HEIC_UNSUPPORTED_MESSAGE}: "${mediaLabel(fileName, media)}"`);
      }

      // A photo is posted the way WhatsApp's own clients post channel media (as stickers are,
      // see newsletterSticker): uploaded to the channel endpoint, and the post citing the
      // upload's handle. Baileys' own path below (chat endpoint, no handle) is accepted by
      // WhatsApp but the post never shows; it stays only for what isn't a JPEG photo.
      if (mediatype === 'image' && mimetype === 'image/jpeg' && Buffer.isBuffer(mediaContent)) {
        const upload = await this.uploadNewsletterMedia(mediaContent, 'image');
        const message: proto.IMessage = {
          imageMessage: {
            url: upload.url,
            directPath: upload.directPath,
            fileSha256: upload.fileSha256,
            fileLength: mediaContent.length,
            mimetype: 'image/jpeg',
            ...(caption ? { caption } : {}),
            ...(width && height ? { width, height } : {}),
            ...(jpegThumbnail ? { jpegThumbnail } : {}),
          },
        };
        this.logger.info(`[newsletter-media] posting photo to ${jid} (${mediaContent.length} bytes) via the channel upload`);
        return await this.sendMessageWithTyping(data.number, message, data?.options, {
          handle: upload.handle,
          mediatype: 'image',
        });
      }

      // A video goes the same way: Baileys' path below was accepted but the post never showed,
      // so videos were refused for channels until now (Dec 11).
      if (mediatype === 'video') {
        const isURL = typeof media === 'string' && /^https?:\/\//.test(media);
        const buf = isURL
          ? Buffer.from((await axios.get(media as string, { responseType: 'arraybuffer', maxContentLength: Infinity, timeout: 60_000 })).data)
          : (media as Buffer);
        const info = await probeVideo(buf);
        const upload = await this.uploadNewsletterMedia(buf, 'video');
        const message: proto.IMessage = {
          videoMessage: {
            url: upload.url,
            directPath: upload.directPath,
            fileSha256: upload.fileSha256,
            fileLength: buf.length,
            mimetype: 'video/mp4',
            ...(caption ? { caption } : {}),
            ...(info.seconds ? { seconds: info.seconds } : {}),
            ...(info.width && info.height ? { width: info.width, height: info.height } : {}),
            ...(info.thumbnail ? { jpegThumbnail: info.thumbnail } : {}),
          },
        };
        this.logger.info(`[newsletter-media] posting video to ${jid} (${buf.length} bytes, ${info.seconds ?? '?'}s) via the channel upload`);
        return await this.sendMessageWithTyping(data.number, message, data?.options, {
          handle: upload.handle,
          mediatype: 'video',
        });
      }

      const content = { [mediatype]: mediaContent, caption, fileName, mimetype, jpegThumbnail, width, height } as any;
      this.logger.info(`[newsletter-media] sending ${mediatype} to ${jid} url=${typeof mediaContent === 'object' && !Buffer.isBuffer(mediaContent) && (mediaContent as any).url ? (mediaContent as any).url : 'buffer'}`);
      const result = await this.sendMessageWithTyping(data.number, content, data?.options);
      this.logger.info(`[newsletter-media] sent keyId=${result?.keyId} messageType=${result?.messageType}`);
      return result;
    }

    const generate = await this.prepareMediaMessage(data.mediaMessage);

    return await this.sendMessageWithTyping(
      data.number,
      { ...generate.message },
      data?.options,
    );
  }

  public async mediaFileMessage(data: MediaFileDto, fileName: string) {
    const ext = fileName.split('.').pop();
    const generate = await this.prepareMediaMessage({
      fileName: fileName,
      media: fileName,
      mediatype: data.mediatype,
      caption: data?.caption,
      extension: ext,
    });

    return await this.sendMessageWithTyping(
      data.number,
      { ...generate.message },
      {
        presence: isNotEmpty(data?.presence) ? data.presence : undefined,
        delay: data?.options?.delay,
        quotedMessage: data?.options?.quotedMessage,
        quotedMessageId: data?.options?.quotedMessageId,
      },
    );
  }

  public async audioWhatsapp(data: SendAudioDto) {
    const generate = await this.prepareMediaMessage({
      media: data.audioMessage.audio,
      mimetype: 'audio/aac',
      mediatype: 'audio',
      convert: data?.options?.convertAudio,
    });

    return this.sendMessageWithTyping(
      data.number,
      { ...generate.message },
      {
        presence: 'recording',
        delay: data?.options?.delay,
        quotedMessage: data?.options?.quotedMessage,
        quotedMessageId: data?.options?.quotedMessageId,
      },
    );
  }

  public async audioWhatsAppFile(data: AudioMessageFileDto, fileName: string) {
    const ext = fileName.split('.').pop();
    const generate = await this.prepareMediaMessage({
      fileName: fileName,
      media: fileName,
      mediatype: 'audio',
      mimetype: 'audio/aac',
      convert: data?.convertAudio as boolean,
      extension: ext,
    });

    return this.sendMessageWithTyping(
      data.number,
      { ...generate.message },
      {
        presence: 'recording',
        delay: data?.options?.delay,
        quotedMessage: data?.options?.quotedMessage,
        quotedMessageId: data?.options?.quotedMessageId,
      },
    );
  }

  public async locationMessage(data: SendLocationDto) {
    return await this.sendMessageWithTyping(
      data.number,
      {
        locationMessage: {
          degreesLatitude: data.locationMessage.latitude,
          degreesLongitude: data.locationMessage.longitude,
          name: data.locationMessage?.name,
          address: data.locationMessage?.address,
        },
      },
      data?.options,
    );
  }

  public async contactMessage(data: SendContactDto) {
    const message: proto.IMessage = {};

    const vcard = (contact: ContactMessage) => {
      return (
        'BEGIN:VCARD\n' +
        'VERSION:3.0\n' +
        'FN:' +
        contact.fullName +
        '\n' +
        'item1.TEL;waid=' +
        contact.wuid +
        ':' +
        contact.phoneNumber +
        '\n' +
        'item1.X-ABLabel:Celular\n' +
        'END:VCARD'
      );
    };

    if (data.contactMessage.length === 1) {
      message.contactMessage = {
        displayName: data.contactMessage[0].fullName,
        vcard: vcard(data.contactMessage[0]),
      };
    } else {
      message.contactsArrayMessage = {
        displayName: `${data.contactMessage.length} contacts`,
        contacts: data.contactMessage.map((contact) => {
          return {
            displayName: contact.fullName,
            vcard: vcard(contact),
          };
        }),
      };
    }

    return await this.sendMessageWithTyping(data.number, { ...message }, data?.options);
  }

  /**
   * Our own identities, as bare ids with the ":deviceId" suffix and "@server" stripped.
   *
   * Both forms are needed: a group addressed by phone number lists us by our PN, one addressed
   * by LID lists us by our LID, and WhatsApp does not always send the `phone_number` attribute
   * alongside a LID (see Baileys' group metadata parsing). Matching on either identity is what
   * makes self-resolution work for every group regardless of its addressingMode.
   */
  private get selfIds(): Set<string> {
    const bare = (jid?: string | null) => (jid ?? '').split('@')[0].split(':')[0];
    return new Set(
      [this.client?.user?.id, (this.client?.user as any)?.lid].map(bare).filter(Boolean),
    );
  }

  /**
   * Tags group payloads with this instance's posting rights, matching fetchAllGroups' output.
   *
   * Only groups that actually carry a participant list are annotated. groups.update is partial —
   * a rename or an announce toggle arrives with no participants — and annotating those would
   * emit isMember:false purely because the event omitted the data, which reads identically to a
   * genuine removal. Such payloads pass through untouched and keep whatever the consumer stored.
   */
  private annotateGroupRights<T extends Partial<GroupMetadata>>(groups: T[]): T[] {
    if (!Array.isArray(groups)) return groups;
    return groups.map((g) => {
      if (!Array.isArray(g?.participants) || g.participants.length === 0) return g;
      const self = g.participants.find((p) => this.isSelfParticipant(p));
      return { ...g, isMember: !!self, isAdmin: !!self?.admin };
    });
  }

  /**
   * groups.upsert / groups.update, annotated and forwarded.
   *
   * Baileys emits the account's complete group list as a groups.update after every
   * groupFetchAllParticipating — each fetchAllGroups call, and every dirty-groups notification
   * WhatsApp sends on its own. Forwarding that inline re-annotated and serialised every group
   * with every participant in one blocking pass. Two changes, neither altering what any
   * consumer ends up with:
   *
   * - A large list is annotated in slices with event-loop yields between them. Lists of at most
   *   GROUP_YIELD_EVERY_GROUPS keep the old synchronous path, so ordinary partial updates
   *   (a rename, an announce toggle) are forwarded exactly as before.
   * - The webhook omits rosters for a bulk list. See withoutBulkRosters.
   *
   * The local websocket hub still gets the full annotated list; it serialises nothing when no
   * client is subscribed.
   */
  private async emitGroupEvent(
    event: 'groups.upsert' | 'groups.update',
    webhookEvent: WebhookEventsType,
    groups: Partial<GroupMetadata>[],
  ) {
    if (!Array.isArray(groups) || groups.length <= GROUP_YIELD_EVERY_GROUPS) {
      const payload = this.annotateGroupRights(groups);
      this.ws.send(this.instance.name, event, payload);
      this.sendDataWebhook(webhookEvent, this.withoutBulkRosters(payload));
      return;
    }
    try {
      const annotated: Partial<GroupMetadata>[] = [];
      for (let i = 0; i < groups.length; i += GROUP_YIELD_EVERY_GROUPS) {
        annotated.push(...this.annotateGroupRights(groups.slice(i, i + GROUP_YIELD_EVERY_GROUPS)));
        await yieldToLoop();
      }
      this.ws.send(this.instance.name, event, annotated);
      await this.sendDataWebhook(webhookEvent, this.withoutBulkRosters(annotated));
    } catch (error) {
      this.logger.error(error);
    }
  }

  /**
   * The group webhook payload with participants removed when it is a bulk sync.
   *
   * wa-send-later-be (buildGroupWebhookEntries) treats a groups.upsert/groups.update in which
   * more than BULK_ROSTER_SYNC_GROUPS groups carry a participants array as a history replay and
   * drops every roster before storing anything. Sending those megabytes only for the backend to
   * discard them cost a full serialisation here and a multi-megabyte POST. Without them the same
   * groups produce the same stored entries there — no roster either way — because the backend
   * reads is_member/is_admin from the flags annotated above, not from the roster.
   *
   * The count mirrors the backend's exactly: groups with an id and a participants array. Keep the
   * two in step; payloads at or under the threshold are sent untouched, rosters included.
   */
  private withoutBulkRosters<T extends Partial<GroupMetadata>>(groups: T[]): T[] {
    if (!Array.isArray(groups)) return groups;
    const rostered = groups.filter((g) => g?.id && Array.isArray(g.participants)).length;
    if (rostered <= BULK_ROSTER_SYNC_GROUPS) return groups;
    return groups.map((g) => {
      if (!g || !('participants' in g)) return g;
      // eslint-disable-next-line @typescript-eslint/no-unused-vars
      const { participants, ...rest } = g;
      return rest as T;
    });
  }

  /** True when a group participant entry refers to this instance. */
  private isSelfParticipant(participant: any): boolean {
    const ids = this.selfIds;
    if (!ids.size) return false;
    const bare = (jid?: string | null) => (jid ?? '').split('@')[0].split(':')[0];
    return [participant?.phoneNumber, participant?.id, participant?.lid, participant?.jid]
      .filter((v) => typeof v === 'string')
      .some((v) => ids.has(bare(v)));
  }

  /**
   * Every group the account is in, with every participant, named.
   *
   * For the largest accounts building this blocked the event loop for seconds at a time, and the
   * backend asks for it on a cadence, so every other request queued behind it. The result is
   * unchanged; three things change how it is produced:
   *
   * - Concurrent callers for the same instance share one in-flight fetch rather than each
   *   asking WhatsApp for, and building, the same list.
   * - At most GROUP_FETCH_CONCURRENCY accounts (default 2) build at once, process-wide.
   * - The build yields to the event loop every GROUP_YIELD_EVERY_PARTICIPANTS participants.
   */
  public fetchAllGroups(): Promise<any> {
    if (!this.allGroupsInFlight) {
      this.allGroupsInFlight = (async () => {
        await groupFetchLimiter.acquire();
        try {
          return await this.buildAllGroups();
        } finally {
          groupFetchLimiter.release();
        }
      })().finally(() => {
        this.allGroupsInFlight = undefined;
      });
    }
    return this.allGroupsInFlight;
  }

  private allGroupsInFlight?: Promise<any>;

  private async buildAllGroups() {
    try {
      const groups = await this.client.groupFetchAllParticipating();
      const groupList = Object.values(groups).filter((g) => g?.id);

      const contacts = await this.repository.contact.findMany({
        where: { instanceId: this.instance.id },
        select: { remoteJid: true, pushName: true },
      });
      const nameMap = new Map(contacts.map((c) => [c.remoteJid, c.pushName]));

      const result = [];
      let sinceYield = 0;
      for (const g of groupList) {
        const participants = g.participants.map((p) => {
          const jid = (p as any).phoneNumber ?? p.id;
          const inMemory = (this.client as any).contacts?.[jid];
          return {
            ...p,
            name: nameMap.get(jid) ?? inMemory?.name ?? inMemory?.notify ?? null,
          };
        });

        // Resolve our own entry here rather than leaving it to the caller: only this process
        // holds both of our identities, so only it can match a group whichever addressing mode
        // the group uses. See isSelfParticipant.
        const self = participants.find((p) => this.isSelfParticipant(p));

        // WhatsApp's bulk answer sometimes leaves a group's participant list out (seen on large
        // groups). Not finding ourselves in an empty list says nothing: report membership as
        // unknown (undefined) then, as annotateGroupRights does for partial events, so the
        // consumer keeps what it had instead of marking the group left and dropping its roster.
        const known = participants.length > 0;
        result.push({
          ...g,
          participants,
          // Posting rights, for consumers to combine: canSend = isMember && (!announce || isAdmin).
          // admin is 'admin' | 'superadmin' | null — both admin kinds may post to announce groups.
          isMember: known ? !!self : undefined,
          isAdmin: known ? !!self?.admin : undefined,
        });

        sinceYield += participants.length;
        if (sinceYield >= GROUP_YIELD_EVERY_PARTICIPANTS) {
          sinceYield = 0;
          await yieldToLoop();
        }
      }
      return result;
    } catch (error) {
      // groupFetchAllParticipating can fail when a deleted group remains in the Baileys
      // socket's in-memory state. Return empty list instead of 500 so the caller is not
      // blocked — the stale state clears itself on the next reconnect.
      this.logger.warn(
        'fetchAllGroups: groupFetchAllParticipating failed (stale deleted group in socket state?): ' +
          error.toString(),
      );
      return [];
    }
  }

  public async reactionMessage(data: SendReactionDto) {
    return await this.sendMessageWithTyping<AnyMessageContent>(
      data.reactionMessage.key.remoteJid,
      {
        react: {
          key: data.reactionMessage.key,
          text: data.reactionMessage.reaction,
        },
      },
    );
  }

  public async linkMessage(data: SendLinkDto) {
    return await this.sendMessageWithTyping(data.number, {
      extendedTextMessage: {
        text: (() => {
          let t = data.linkMessage.link;
          if (data.linkMessage?.text) {
            t += '\n\n';
            t += data.linkMessage.text;
          }
          return t;
        })(),
        canonicalUrl: data.linkMessage.link,
        matchedText: data.linkMessage?.link,
        previewType: proto.Message.ExtendedTextMessage.PreviewType.IMAGE,
        title: data.linkMessage?.title || data.linkMessage?.link,
        description: data.linkMessage?.description,
        jpegThumbnail: await (async () => {
          if (data.linkMessage?.thumbnailUrl) {
            try {
              const response = await axios.get(data.linkMessage.thumbnailUrl, {
                responseType: 'arraybuffer',
              });
              return new Uint8Array(response.data);
            } catch (error) {
              //
            }
          }
        })(),
      },
    });
  }

  public async pollMessage(data: SendPollDto) {
    const selectableCount = data.pollMessage.selectableCount ?? 0;

    const pollData = {
      name: data.pollMessage.name,
      selectableOptionsCount: selectableCount,
      options: data.pollMessage.values.map((v) => ({ optionName: v })),
      pollType: proto.Message.PollType.POLL,
      pollContentType: proto.Message.PollContentType.TEXT,
    };

    // selectableCount === 1 → single-select → V3; otherwise multi-select → V1
    const pollKey = selectableCount === 1 ? 'pollCreationMessageV3' : 'pollCreationMessage';
    const message: proto.IMessage = {
      [pollKey]: pollData,
      messageContextInfo: { messageSecret: randomBytes(32) },
    };

    return await this.sendMessageWithTyping(data.number, message, data?.options);
  }

  public async quizMessage(data: SendQuizDto) {
    const jid = this.createJid(data.number);
    if (!isJidNewsletter(jid)) {
      throw new BadRequestException('Quiz can only be sent to channels (@newsletter)');
    }

    const message: proto.IMessage = {
      pollCreationMessageV3: {
        name: data.quizMessage.name,
        selectableOptionsCount: 1,
        options: data.quizMessage.values.map((v) => ({ optionName: v })),
        pollType: proto.Message.PollType.QUIZ,
        pollContentType: proto.Message.PollContentType.TEXT,
        correctAnswer: { optionName: data.quizMessage.correctAnswer },
      },
      messageContextInfo: { messageSecret: randomBytes(32) },
    };

    return await this.sendMessageWithTyping(data.number, message, data?.options);
  }

  public async eventMessage(data: SendEventDto) {
    const startDate = new Date(data.eventMessage.startDate);
    if (isNaN(startDate.getTime())) {
      throw new BadRequestException('Invalid startDate — must be a valid ISO date string');
    }

    const endDate = data.eventMessage.endDate ? new Date(data.eventMessage.endDate) : undefined;
    if (endDate && isNaN(endDate.getTime())) {
      throw new BadRequestException('Invalid endDate — must be a valid ISO date string');
    }

    const startTime = Math.floor(startDate.getTime() / 1000);

    // When call type is provided, auto-generate the WhatsApp call link via the socket
    let joinLink: string | undefined;
    if (data.eventMessage.call) {
      const prefix =
        data.eventMessage.call === 'audio'
          ? 'https://call.whatsapp.com/voice/'
          : 'https://call.whatsapp.com/video/';
      const token = await this.client.createCallLink(data.eventMessage.call, { startTime });
      if (token) {
        joinLink = prefix + token;
      }
    }

    const location = data.eventMessage.location
      ? { name: data.eventMessage.location }
      : undefined;

    // Build proto directly — hasReminder/reminderOffsetSec exist in the proto but are
    // not exposed in Baileys' high-level EventMessageOptions
    const message: proto.IMessage = {
      eventMessage: {
        name: data.eventMessage.name,
        description: data.eventMessage.description,
        startTime,
        endTime: endDate ? Math.floor(endDate.getTime() / 1000) : undefined,
        location,
        joinLink,
        isCanceled: data.eventMessage.isCancelled ?? false,
        // isScheduleCall is only meaningful when a call link is generated
        isScheduleCall: !!data.eventMessage.call,
        // WA defaults: reminder ON at 1 hour, guests OFF
        hasReminder: data.eventMessage.hasReminder ?? true,
        reminderOffsetSec: data.eventMessage.reminderOffsetSec ?? 3600,
        extraGuestsAllowed: data.eventMessage.extraGuestsAllowed ?? false,
      },
      messageContextInfo: {
        messageSecret: randomBytes(32),
      },
    };

    return await this.sendMessageWithTyping(data.number, message, data?.options);
  }

  public async stickerMessage(data: SendStickerDto) {
    if (isJidNewsletter(this.createJid(data.number))) {
      return this.newsletterSticker(data);
    }
    const generate = await this.prepareMediaMessage({
      media: data.stickerMessage.sticker,
      mediatype: 'sticker' as any,
      mimetype: 'image/webp',
    });

    // A Lottie sticker goes inside lottieStickerMessage, as WhatsApp sends its own.
    const message = generate.message.stickerMessage?.isLottie
      ? { lottieStickerMessage: { message: { stickerMessage: generate.message.stickerMessage } } }
      : { ...generate.message };

    return await this.sendMessageWithTyping(data.number, message as any, data?.options);
  }

  /**
   * A sticker posted to a channel. Channels reject the encrypted upload prepareMediaMessage does,
   * so — as mediaMessage does for channel photos — the sticker goes to client.sendMessage as raw
   * content, which takes Baileys' unencrypted channel upload. Same 512px WebP conversion as a
   * chat sticker. WhatsApp's own .was stickers can't go this way: they are signed for the
   * encrypted path, so a channel gets a clear refusal rather than a broken post.
   */
  private async newsletterSticker(data: SendStickerDto) {
    const source = data.stickerMessage.sticker;
    let input: Buffer;
    if (/^https?:\/\//.test(source)) {
      input = Buffer.from((await this.downloadMedia(source)).data);
    } else {
      input = Buffer.from(source.replace(/^data:[^,]*,/, ''), 'base64');
    }
    if (input.subarray(0, 4).toString('binary') === 'PK\x03\x04') {
      throw new BadRequestException(
        "WhatsApp's own animated stickers can't be posted to a channel. Pick another sticker.",
      );
    }
    if (isHeicBuffer(input)) {
      throw new BadRequestException(`${HEIC_UNSUPPORTED_MESSAGE}: "sticker"`);
    }
    const { media, animated } = await this.toStickerWebp(input);
    // WhatsApp's own channel posts of a moving sticker carry firstFrameLength (the bytes up to
    // the end of the first frame), and Baileys never sets it; without it the post is accepted
    // but never shows in the channel.
    const firstFrameLength = animated ? webpFirstFrameLength(media) : undefined;
    this.logger.info(
      `[newsletter-media] sending sticker to ${data.number} (${media.length} bytes, animated=${animated}, firstFrameLength=${firstFrameLength})`,
    );
    const upload = await this.uploadNewsletterMedia(media, 'image');
    const message: proto.IMessage = {
      stickerMessage: {
        url: upload.url,
        directPath: upload.directPath,
        fileSha256: upload.fileSha256,
        fileLength: media.length,
        mimetype: 'image/webp',
        isAnimated: animated,
        ...(firstFrameLength ? { firstFrameLength } : {}),
        stickerSentTs: Date.now(),
      },
    };
    return await this.sendMessageWithTyping(data.number, message, data?.options, {
      handle: upload.handle,
      mediatype: 'sticker',
    });
  }

  /**
   * Uploads channel media unencrypted to WhatsApp's channel endpoint
   * (/newsletter/newsletter-<type>/<sha256>), as WhatsApp's own clients do. Its reply carries
   * a handle that the post must cite; Baileys' upload drops it (and uses the chat endpoint).
   * `type` is the upload kind: "image" for photos and stickers.
   */
  /**
   * Posts a WhatsApp Status (status@broadcast). WhatsApp's own apps send a status to the poster's
   * status audience; a linked device has to name every viewer (`statusJidList`), so:
   *  - audience "contacts": the account's saved contacts (a contact whose name isn't just its
   *    number), the same people as WhatsApp's default "My contacts";
   *  - audience "selected": `viewers`, numbers or JIDs.
   * The account itself is always added, so the status shows under "My status" on the phone.
   * Text takes a background colour (#RRGGBB) and a font (0-9); a photo or video a caption.
   */
  public async sendStatus(data: SendStatusDto) {
    // How many people would see it, without posting (the scheduler shows "Shown to N contacts").
    if (data.dryRun) return { viewers: (await this.statusViewers(data)).length - 1 };
    if (data.deleteKeyId) {
      const statusJidList = await this.statusViewers(data);
      const key = { remoteJid: 'status@broadcast', fromMe: true, id: String(data.deleteKeyId) };
      await this.client.sendMessage('status@broadcast', { delete: key }, { statusJidList, broadcast: true } as any);
      this.logger.info(`[status] deleted ${key.id}`);
      return { deleted: key.id };
    }

    let content: AnyMessageContent;
    if (data.type === 'text') {
      const text = (data.text ?? '').trim();
      if (!text) throw new BadRequestException('A text status needs text');
      content = { text };
    } else if (data.type === 'image' || data.type === 'video') {
      if (!data.media) throw new BadRequestException(`A ${data.type} status needs media`);
      const media = /^https?:\/\//.test(data.media) ? { url: data.media } : Buffer.from(data.media, 'base64');
      content = { [data.type]: media, ...(data.caption ? { caption: data.caption } : {}) } as AnyMessageContent;
    } else {
      throw new BadRequestException('type must be text, image or video');
    }

    const statusJidList = await this.statusViewers(data);
    const m = await this.client.sendMessage('status@broadcast', content, {
      statusJidList,
      broadcast: true,
      ...(data.type === 'text'
        ? {
            backgroundColor: /^#[0-9a-f]{6}$/i.test(data.backgroundColor ?? '') ? data.backgroundColor : '#1E6B52',
            font: Number.isInteger(data.font) && data.font >= 0 && data.font <= 9 ? data.font : 1,
          }
        : {}),
    } as any);
    this.logger.info(`[status] posted ${data.type} to ${statusJidList.length} viewer(s) keyId=${m?.key?.id}`);
    return {
      keyId: m?.key?.id,
      keyRemoteJid: 'status@broadcast',
      keyFromMe: true,
      viewers: statusJidList.length,
      messageType: Object.keys(m?.message ?? {})[0],
    };
  }

  /** Who sees a status: see sendStatus. Always includes the account itself. */
  private async statusViewers(data: SendStatusDto): Promise<string[]> {
    const own = jidNormalizedUser(this.instance.ownerJid);
    const list = new Set<string>();
    if (data.audience === 'selected' || data.viewers?.length) {
      for (const v of data.viewers ?? []) {
        const jid = this.createJid(String(v));
        if (jid.endsWith('@s.whatsapp.net') || jid.endsWith('@lid')) list.add(jid);
      }
      if (!list.size) throw new BadRequestException('No viewers: pick at least one person');
    } else {
      const contacts = await this.repository.contact.findMany({
        where: { instanceId: this.instance.id, remoteJid: { endsWith: '@s.whatsapp.net' } },
        select: { remoteJid: true, pushName: true },
      });
      for (const c of contacts) {
        const name = (c.pushName ?? '').trim();
        // A saved contact carries its address-book name; an unsaved one its own JID or number.
        if (!name || name === c.remoteJid || /^[\d+\s()-]+$/.test(name)) continue;
        list.add(c.remoteJid);
      }
      if (!list.size) throw new BadRequestException('No saved contacts to show the status to');
    }
    if (own) list.add(own);
    return [...list];
  }

  private async uploadNewsletterMedia(
    data: Buffer,
    type: 'image' | 'video' | 'document' | 'audio',
  ): Promise<{ url: string; directPath: string; handle: string; fileSha256: Buffer }> {
    const fileSha256 = createHash('sha256').update(data).digest();
    const token = fileSha256.toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
    let conn = await (this.client as any).refreshMediaConn(false);
    let lastError: unknown;
    for (let attempt = 0; attempt < 2; attempt++) {
      for (const { hostname } of conn.hosts ?? []) {
        try {
          const res = await axios.post(
            `https://${hostname}/newsletter/newsletter-${type}/${token}?auth=${encodeURIComponent(conn.auth)}&token=${token}`,
            data,
            {
              headers: { 'Content-Type': 'application/octet-stream', Origin: 'https://web.whatsapp.com' },
              maxBodyLength: Infinity,
              timeout: 60_000,
            },
          );
          const body = res.data ?? {};
          if (body.direct_path && body.handle) {
            return { url: body.url, directPath: body.direct_path, handle: body.handle, fileSha256 };
          }
          lastError = new Error(`channel upload gave no handle: ${JSON.stringify(body).slice(0, 200)}`);
        } catch (error) {
          lastError = error;
        }
      }
      conn = await (this.client as any).refreshMediaConn(true);
    }
    throw new BadRequestException(`Channel media upload failed: ${(lastError as Error)?.message ?? lastError}`);
  }

  /**
   * Forwards a stored message, as WhatsApp's Forward does: the same message (files included, no
   * re-upload) marked "Forwarded", to each chat. Saved and announced like any other send.
   */
  public async forwardMessage(data: ForwardMessage) {
    const raw = String(data.id);
    const message = await this.repository.message.findFirst({
      where: {
        instanceId: this.instance.id,
        ...(/^\d+$/.test(raw) ? { OR: [{ id: Number.parseInt(raw) }, { keyId: raw }] } : { keyId: raw }),
      },
      orderBy: { id: 'desc' },
    });
    if (!message) {
      throw { status: 404, error: 'Not Found', message: ['Message not found'] };
    }
    const original = {
      key: {
        id: message.keyId,
        fromMe: message.keyFromMe,
        remoteJid: message.keyRemoteJid,
        participant: message.keyParticipant ?? undefined,
      },
      message: { [message.messageType]: withoutPollSecret(message.content) as any },
    } as WAMessage;
    const sent = [];
    for (const to of data.to) {
      sent.push(await this.sendMessageWithTyping(to, { forward: original } as AnyMessageContent));
    }
    return sent;
  }

  /** A pin both sides see, as in WhatsApp: for 24 hours, 7 days (its default) or 30 days. */
  public async pinMessage(data: PinMessage) {
    try {
      const raw = String(data.id);
      const message = await this.repository.message.findFirst({
        where: {
          instanceId: this.instance.id,
          ...(/^\d+$/.test(raw) ? { OR: [{ id: Number.parseInt(raw) }, { keyId: raw }] } : { keyId: raw }),
        },
        orderBy: { id: 'desc' },
      });
      if (!message) {
        throw new Error('Message not found');
      }
      const key: proto.IMessageKey = {
        id: message.keyId,
        fromMe: message.keyFromMe,
        remoteJid: message.keyRemoteJid,
        participant: message?.keyParticipant,
      };
      return await this.client.sendMessage(message.keyRemoteJid, {
        pin: key,
        type: data.pin ? proto.PinInChat.Type.PIN_FOR_ALL : proto.PinInChat.Type.UNPIN_FOR_ALL,
        ...(data.pin ? { time: data.time ?? 604800 } : {}),
      } as AnyMessageContent);
    } catch (error) {
      this.logger.error(error);
      throw new BadRequestException(error.toString());
    }
  }

  public async editMessage(data: EditMessage) {
    try {
      // The same lookup as pinMessage: a missing id must never fall through to "any message".
      const raw = String(data.id ?? '').trim();
      if (!raw) {
        throw new Error('Message id is required');
      }
      const message = await this.repository.message.findFirst({
        where: {
          instanceId: this.instance.id,
          ...(/^\d+$/.test(raw) ? { OR: [{ id: Number.parseInt(raw) }, { keyId: raw }] } : { keyId: raw }),
        },
        orderBy: { id: 'desc' },
      });
      if (!message) {
        throw new Error('Message not found');
      }
      const messageKey: proto.IMessageKey = {
        id: message.keyId,
        fromMe: message.keyFromMe,
        remoteJid: message.keyRemoteJid,
        participant: message?.keyParticipant,
      };

      return await this.sendMessageWithTyping<AnyMessageContent>(message.keyRemoteJid, {
        edit: messageKey,
        text: data.text,
      });
    } catch (error) {
      this.logger.error(error);
      throw new BadRequestException(error.toString());
    }
  }

  /** The newest stored event with this WhatsApp id (or our row id), if it is an event. */
  private async findEvent(id: string) {
    const event = await this.repository.message.findFirst({
      where: {
        instanceId: this.instance.id,
        ...(/^\d+$/.test(id) ? { OR: [{ id: Number.parseInt(id) }, { keyId: id }] } : { keyId: id }),
      },
      orderBy: { id: 'desc' },
    });
    return event && isEventType(event.messageType) ? event : undefined;
  }

  /** The event's content to store: the new event as WhatsApp's JSON, its secret kept. */
  private storedEvent(event: proto.Message.IEventMessage, content: Record<string, any>) {
    const json = proto.Message.EventMessage.fromObject({ ...event, contextInfo: undefined }).toJSON();
    return {
      ...json,
      [POLL_SECRET_KEY]: content[POLL_SECRET_KEY],
      ...(content[POLL_ADDRESSING_KEY] ? { [POLL_ADDRESSING_KEY]: content[POLL_ADDRESSING_KEY] } : {}),
    } as PrismType.Prisma.JsonObject;
  }

  /**
   * Reads an incoming (or our own phone's) event edit or cancellation with the event's stored
   * secret, and brings the stored event up to date: `{ eventId, ...the new details }`. Undefined
   * when the event or its secret is unknown, as for events from before secrets were kept.
   */
  private async readEventEditOf(
    received: WAMessage,
    user: { jid?: string; lid?: string },
    group: { jid?: string; lid?: string },
  ) {
    try {
      const enc = received.message?.secretEncryptedMessage;
      const eventId = enc?.targetMessageKey?.id;
      if (!eventId) {
        return undefined;
      }
      const event = await this.findEvent(eventId);
      const content = event?.content as Record<string, any>;
      const secret = content?.[POLL_SECRET_KEY];
      if (typeof secret !== 'string') {
        return undefined;
      }
      const me = this.ownVoteJids();
      const read = readEventEdit(enc, {
        eventSecret: Buffer.from(secret, 'base64'),
        eventMsgId: eventId,
        creators: event.keyFromMe
          ? [me.pn, me.lid]
          : event.isGroup
            ? [event.keyParticipant, event.keyParticipantLid]
            : [event.keyRemoteJid, event.keyLid],
        editors: received.key.fromMe
          ? [me.pn, me.lid]
          : isJidGroup(received.key.remoteJid)
            ? [group?.jid, group?.lid]
            : [user?.jid, user?.lid],
      });
      if (!read) {
        this.logger.warn(`event edit for ${eventId} could not be decrypted`);
        return undefined;
      }
      await this.repository.message.update({
        where: { id: event.id },
        data: { content: this.storedEvent(read.event, content) },
      });
      return { eventId, ...eventFields(read.event) };
    } catch (error) {
      this.logger.error(error);
      return undefined;
    }
  }

  /**
   * A message's edit made on WhatsApp, as `{ messageId, text, at }` (at: unix seconds): a
   * protocolMessage edit, history's editedMessage, or the secretEncryptedMessage WhatsApp now sends,
   * read with the message's kept secret. The kept message takes the new words too (unless a newer
   * edit is on it already), so reading it back later shows it edited. `batch`: history's messages
   * not kept yet, looked in first. Undefined when it isn't a message's edit or can't be read (the
   * message or its secret unknown, as for messages kept before secrets were).
   */
  private async readMessageEditOf(edit: PrismType.Message, batch?: Map<string, PrismType.Message>) {
    try {
      const content = edit.content as Record<string, any>;
      let messageId: string | undefined;
      let message: any;
      if (edit.messageType === 'protocolMessage' && isProtocolEdit(content)) {
        messageId = content?.key?.id;
        message = { protocolMessage: content };
      } else if (edit.messageType === 'editedMessage') {
        messageId = content?.message?.protocolMessage?.key?.id ?? edit.keyId;
        message = { editedMessage: content };
      } else if (edit.messageType === 'secretEncryptedMessage' && isSecretMessageEdit(content)) {
        messageId = content?.targetMessageKey?.id;
        if (!messageId) {
          return undefined;
        }
        const target = batch?.get(messageId) ?? (await this.findEditable(messageId));
        const secret = (target?.content as Record<string, unknown> | null)?.[POLL_SECRET_KEY];
        if (!target || typeof secret !== 'string') {
          return undefined;
        }
        // Who sent the message and who edited it, by each name they may go by.
        const me = this.ownVoteJids();
        const by = (row: PrismType.Message) =>
          (row.keyFromMe
            ? [me.pn, me.lid]
            : isJidGroup(row.keyRemoteJid)
              ? [row.keyParticipant, row.keyParticipantLid]
              : [row.keyRemoteJid, row.keyLid]
          )
            .filter(Boolean)
            .map((jid) => jidNormalizedUser(jid));
        message = readMessageEdit(content, {
          secret: Buffer.from(secret, 'base64'),
          messageId,
          creators: by(target),
          editors: by(edit),
        });
        if (!message) {
          this.logger.warn(`message edit for ${messageId} could not be decrypted`);
          return undefined;
        }
      } else {
        return undefined;
      }
      const text = editedTextOf(message);
      if (!messageId || !text) {
        return undefined;
      }
      const at = editedAtOf(message) ?? (Number(edit.messageTimestamp) || Math.floor(Date.now() / 1000));
      await this.keepEdit(messageId, text, at, batch);
      return { messageId, text, at };
    } catch (error) {
      this.logger.error(error);
      return undefined;
    }
  }

  /** The newest kept message with this WhatsApp id, not counting edits and other changes to it. */
  private async findEditable(keyId: string) {
    return await this.repository.message.findFirst({
      where: {
        instanceId: this.instance.id,
        keyId,
        messageType: { notIn: ['protocolMessage', 'secretEncryptedMessage', 'editedMessage'] },
      },
      orderBy: { id: 'desc' },
    });
  }

  /**
   * An edit's words kept on the message it edits (its text, or its caption), with when it was
   * made: in history's batch and kept already alike. An older edit than the one there changes nothing.
   */
  private async keepEdit(messageId: string, text: string, at: number, batch?: Map<string, PrismType.Message>) {
    const edited = (row: PrismType.Message) => {
      const field = EDITED_FIELD[row.messageType];
      const content = row.content as Record<string, unknown> | null;
      if (!field || !content || typeof content !== 'object' || Number(content[EDITED_AT_KEY] ?? 0) > at) {
        return undefined;
      }
      return { ...content, [field]: text, [EDITED_AT_KEY]: at };
    };
    const pending = batch?.get(messageId);
    const next = pending && edited(pending);
    if (next) {
      pending.content = next as PrismType.Prisma.JsonObject;
    }
    const row = await this.findEditable(messageId);
    const kept = row && edited(row);
    if (kept) {
      await this.repository.message.update({ where: { id: row.id }, data: { content: kept as PrismType.Prisma.JsonObject } });
    }
  }

  /**
   * History's edits read and kept on what they edit (in the same batch, or kept before), and edits
   * kept before that couldn't be read then: read now that the message they edit came with its secret.
   */
  private async withEdits(rows: PrismType.Message[]) {
    const changes = new Set(['protocolMessage', 'secretEncryptedMessage', 'editedMessage']);
    const batch = new Map(rows.filter((r) => !changes.has(r.messageType)).map((r) => [r.keyId, r] as const));
    for (const raw of rows) {
      if (!changes.has(raw.messageType)) continue;
      const messageEdit = await this.readMessageEditOf(raw, batch);
      if (messageEdit) {
        raw.content = { ...(raw.content as object), messageEdit } as PrismType.Prisma.JsonObject;
      }
    }
    const withSecret = [...batch.values()]
      .filter((r) => typeof (r.content as Record<string, unknown> | null)?.[POLL_SECRET_KEY] === 'string')
      .map((r) => r.keyId);
    if (!withSecret.length) return;
    const unread = await this.repository.$queryRaw<PrismType.Message[]>`
      SELECT * FROM "Message"
      WHERE "instanceId" = ${this.instance.id}
        AND "messageType" = 'secretEncryptedMessage'
        AND content->'targetMessageKey'->>'id' = ANY(${withSecret})
        AND NOT (content ? 'messageEdit')`.catch(() => [] as PrismType.Message[]);
    for (const row of unread) {
      const messageEdit = await this.readMessageEditOf(row, batch);
      if (messageEdit) {
        await this.repository.message
          .update({ where: { id: row.id }, data: { content: { ...(row.content as object), messageEdit } } })
          .catch(() => undefined);
      }
    }
  }

  /**
   * Edits or cancels an event this number sent, as WhatsApp's Edit event / Cancel event do: the
   * whole new event, encrypted with the event's stored secret (a secretEncryptedMessage of type
   * EVENT_EDIT), so both sides see the new details. A cancelled event keeps its details and can
   * no longer be edited. Only for events whose secret was kept (sent or received since then).
   */
  public async editEvent(data: EditEvent) {
    const raw = String(data.id ?? '').trim();
    const stored = raw ? await this.findEvent(raw) : undefined;
    if (!stored) {
      throw new NotFoundException('Event not found');
    }
    if (!stored.keyFromMe) {
      throw new BadRequestException('Only events this number sent can be edited');
    }
    if (isJidNewsletter(stored.keyRemoteJid)) {
      throw new BadRequestException('Channel events can only be edited from the phone');
    }
    const content = stored.content as Record<string, any>;
    if (typeof content?.[POLL_SECRET_KEY] !== 'string') {
      throw new NotFoundException('This event can only be edited from the phone');
    }
    const current = proto.Message.EventMessage.fromObject(withoutPollSecret(content));
    if (current.isCanceled) {
      throw new BadRequestException('This event was cancelled');
    }

    const changes = data.event ?? {};
    let next: proto.Message.IEventMessage;
    if (changes.isCanceled) {
      // Cancelling changes nothing else, as on the phone.
      next = { ...current, contextInfo: undefined, isCanceled: true };
    } else {
      const name = changes.name?.trim();
      if (!name) {
        throw new BadRequestException('The event needs a name');
      }
      const startTime = changes.startTime ?? Number(current.startTime?.toString());
      if (!startTime) {
        throw new BadRequestException('The event needs a start time');
      }
      const endTime =
        changes.endTime === null
          ? undefined
          : (changes.endTime ?? (Number(current.endTime?.toString()) || undefined));
      if (endTime && endTime <= startTime) {
        throw new BadRequestException('The event must end after it starts');
      }
      const location =
        changes.location === undefined
          ? current.location
          : changes.location?.trim()
            ? { name: changes.location.trim() }
            : undefined;

      // The call link: kept when its kind is unchanged, a new one when the kind changes.
      let joinLink = current.joinLink || undefined;
      if (changes.call === 'none' || changes.joinLink === null) {
        joinLink = undefined;
      } else if (changes.call) {
        const prefix =
          changes.call === 'audio'
            ? 'https://call.whatsapp.com/voice/'
            : 'https://call.whatsapp.com/video/';
        if (!joinLink?.startsWith(prefix)) {
          const token = await this.client.createCallLink(changes.call, { startTime });
          joinLink = token ? prefix + token : undefined;
        }
      } else if (typeof changes.joinLink === 'string') {
        joinLink = changes.joinLink.trim() || undefined;
      }

      next = {
        ...current,
        contextInfo: undefined,
        name,
        description: changes.description === undefined ? current.description : changes.description,
        startTime,
        endTime,
        location,
        joinLink,
        isScheduleCall: !!joinLink && (!!changes.call || !!current.isScheduleCall),
        isCanceled: false,
      };
    }

    const addressing: PollAddressing =
      content[POLL_ADDRESSING_KEY] ?? (stored.keyRemoteJid ? 'pn' : 'lid');
    const lid = addressing === 'lid';
    const me = this.ownVoteJids();
    const self = (lid ? me.lid : me.pn) ?? me.pn ?? me.lid;
    const chat = stored.isGroup
      ? stored.keyRemoteJid
      : ((lid ? stored.keyLid : stored.keyRemoteJid) ?? stored.keyRemoteJid ?? stored.keyLid);
    if (!chat || !self) {
      throw new BadRequestException('Cannot tell which chat this event belongs to');
    }

    try {
      const targetMessageKey = { remoteJid: chat, fromMe: true, id: stored.keyId };
      const message: proto.IMessage = {
        secretEncryptedMessage: {
          targetMessageKey,
          ...encryptEventEdit(next, {
            eventSecret: Buffer.from(content[POLL_SECRET_KEY], 'base64'),
            eventMsgId: stored.keyId,
            eventCreatorJid: self,
            editorJid: self,
          }),
          secretEncType: proto.Message.SecretEncryptedMessage.SecretEncType.EVENT_EDIT,
        },
      };
      // The stanza WhatsApp sends for an event edit: type "event", edit="1" and an
      // event_type="edit" meta node (Baileys would type it "text" and add neither).
      const keyId = await this.client.relayMessage(chat, message, {
        additionalAttributes: { type: 'event', edit: '1' },
        additionalNodes: [{ tag: 'meta', attrs: { event_type: 'edit' }, content: undefined }],
      });

      await this.repository.message.update({
        where: { id: stored.id },
        data: { content: this.storedEvent(next, content) },
      });

      // Saved and announced like an edit made on the phone, the new details already named.
      const messageSent = {
        keyId,
        keyFromMe: true,
        keyRemoteJid: stored.keyRemoteJid ?? chat,
        keyLid: stored.keyLid,
        messageType: 'secretEncryptedMessage',
        content: {
          targetMessageKey,
          secretEncType: 'EVENT_EDIT',
          eventEdit: { eventId: stored.keyId, ...eventFields(next) },
        },
        messageTimestamp: Math.floor(Date.now() / 1000),
        instanceId: this.instance.id,
        device: 'web',
        isGroup: !!stored.isGroup,
      } as Partial<PrismType.Message>;
      if (await this.keepsMessages()) {
        const id = await this.saveMessage(messageSent as PrismType.Message);
        if (id) messageSent.id = id;
      }
      this.ws.send(this.instance.name, 'messages.upsert', messageSent);
      this.sendDataWebhook('messagesUpsert', messageSent).catch((error) =>
        this.logger.error(error),
      );
      return messageSent;
    } catch (error) {
      this.logger.error(error);
      throw new BadRequestException(error.toString());
    }
  }

  /** This number's own jids, phone-number form and LID, without the device suffix. */
  private ownVoteJids() {
    const pn = this.client?.user?.id ? jidNormalizedUser(this.client.user.id) : this.instance.ownerJid;
    const lid = this.client?.user?.lid ? jidNormalizedUser(this.client.user.lid) : undefined;
    return { pn, lid };
  }

  /** The newest stored poll with this WhatsApp id, if it is a poll. */
  private async findPoll(keyId: string) {
    const poll = await this.repository.message.findFirst({
      where: { instanceId: this.instance.id, keyId },
      orderBy: { id: 'desc' },
    });
    return poll && isPollType(poll.messageType) ? poll : undefined;
  }

  /**
   * Names the choices of an incoming (or our own phone's) poll vote, from the poll's stored
   * secret: `{ pollId, options, voter }`. Undefined when the poll or its secret is unknown, as for
   * polls from before secrets were kept. An empty `options` is a vote taken back.
   */
  private async readVote(
    received: WAMessage,
    user: { jid?: string; lid?: string },
    group: { jid?: string; lid?: string },
  ) {
    try {
      const update = received.message?.pollUpdateMessage;
      const pollId = update?.pollCreationMessageKey?.id;
      if (!pollId || !update.vote?.encPayload || !update.vote?.encIv) {
        return undefined;
      }
      const poll = await this.findPoll(pollId);
      const content = poll?.content as Record<string, any>;
      const secret = content?.[POLL_SECRET_KEY];
      if (typeof secret !== 'string') {
        return undefined;
      }
      const me = this.ownVoteJids();
      const creators = poll.keyFromMe
        ? [me.pn, me.lid]
        : poll.isGroup
          ? [poll.keyParticipant, poll.keyParticipantLid]
          : [poll.keyRemoteJid, poll.keyLid];
      const voters = received.key.fromMe
        ? [me.pn, me.lid]
        : isJidGroup(received.key.remoteJid)
          ? [group?.jid, group?.lid]
          : [user?.jid, user?.lid];
      const read = readPollVote(update.vote, {
        pollEncKey: Buffer.from(secret, 'base64'),
        pollMsgId: pollId,
        creators,
        voters,
        optionNames: (content.options ?? []).map((o: any) => String(o?.optionName ?? '')),
      });
      if (!read) {
        this.logger.warn(`poll vote for ${pollId} could not be decrypted`);
        return undefined;
      }
      // The jid form that worked is how this chat's votes are encrypted: cast ours the same way.
      if (content[POLL_ADDRESSING_KEY] !== read.addressing) {
        await this.repository.message.update({
          where: { id: poll.id },
          data: { content: { ...content, [POLL_ADDRESSING_KEY]: read.addressing } },
        });
      }
      return { pollId, options: read.options, voter: read.voterJid };
    } catch (error) {
      this.logger.error(error);
      return undefined;
    }
  }

  /**
   * Which of `jids` this number has chatted 1:1 with, and when and how much (ContactActivity).
   * Keyed by the account's phone number, so it spans every pairing of this number.
   */
  public async contactActivity(data: ContactActivityDto) {
    const ownerNumber = ownerNumberOf(this.instance.ownerJid || this.client?.user?.id);
    if (!ownerNumber) {
      throw new BadRequestException('Instance is not paired to a number yet');
    }
    // `self`: this account's own ids, so a caller listing a group's members can leave the
    // owner out even where the group only names them by LID.
    const lid = this.client?.user?.lid ? jidNormalizedUser(this.client.user.lid) : null;
    return {
      known: await findKnownContacts(this.repository, ownerNumber, data.jids),
      self: { pn: `${ownerNumber}@s.whatsapp.net`, lid },
      ...(data.coverage ? { coverage: await historyCoverage(this.repository, ownerNumber) } : {}),
    };
  }

  /**
   * Votes in a poll as this number, as tapping the options in WhatsApp does: `options` replaces
   * our previous choice, and an empty list takes the vote back. Only for polls whose secret was
   * kept (sent or received since then).
   */
  public async pollVote(data: PollVote) {
    const raw = String(data.id ?? '').trim();
    const poll = raw ? await this.findPoll(raw) : undefined;
    if (!poll) {
      throw new NotFoundException('Poll not found');
    }
    const content = poll.content as Record<string, any>;
    const secret = content?.[POLL_SECRET_KEY];
    if (typeof secret !== 'string') {
      throw new NotFoundException('This poll can only be voted on from the phone');
    }
    if (isJidNewsletter(poll.keyRemoteJid)) {
      throw new BadRequestException('Channel polls can only be voted on from the phone');
    }

    const names: string[] = (content.options ?? []).map((o: any) => String(o?.optionName ?? ''));
    // Matched as written, else ignoring outer spaces (callers may keep options trimmed); the
    // vote names each by the poll's own text, which is what WhatsApp hashes.
    const resolve = (o: string) =>
      names.find((n) => n === o) ?? names.find((n) => n.trim() === o.trim());
    const unknown = (data.options ?? []).filter((o) => resolve(o) === undefined);
    const options = [...new Set((data.options ?? []).map(resolve).filter((o) => o !== undefined))];
    if (unknown.length) {
      throw new BadRequestException(`Not an option of this poll: ${unknown.join(', ')}`);
    }
    const selectable = Number(content.selectableOptionsCount ?? 0);
    if (selectable > 0 && options.length > selectable) {
      throw new BadRequestException(`This poll allows at most ${selectable} choice(s)`);
    }

    const addressing: PollAddressing =
      content[POLL_ADDRESSING_KEY] ?? (poll.keyRemoteJid ? 'pn' : 'lid');
    const lid = addressing === 'lid';
    const me = this.ownVoteJids();
    const self = (lid ? me.lid : me.pn) ?? me.pn ?? me.lid;
    const chat = poll.isGroup
      ? poll.keyRemoteJid
      : ((lid ? poll.keyLid : poll.keyRemoteJid) ?? poll.keyRemoteJid ?? poll.keyLid);
    const sender = poll.isGroup
      ? ((lid ? poll.keyParticipantLid : poll.keyParticipant) ??
        poll.keyParticipant ??
        poll.keyParticipantLid)
      : chat;
    const creator = poll.keyFromMe ? self : sender;
    if (!chat || !self || !creator) {
      throw new BadRequestException('Cannot tell who this poll belongs to');
    }

    try {
      const message: proto.IMessage = {
        pollUpdateMessage: {
          pollCreationMessageKey: {
            remoteJid: chat,
            fromMe: poll.keyFromMe,
            id: poll.keyId,
            participant: poll.isGroup && !poll.keyFromMe ? creator : undefined,
          },
          vote: encryptPollVote(options, {
            pollEncKey: Buffer.from(secret, 'base64'),
            pollMsgId: poll.keyId,
            pollCreatorJid: creator,
            voterJid: self,
          }),
          senderTimestampMs: Date.now(),
        },
      };
      const keyId = await this.client.relayMessage(chat, message, {
        additionalNodes: [{ tag: 'meta', attrs: { polltype: 'vote' }, content: undefined }],
      });

      // Saved and announced like a vote cast on the phone, choices already named.
      const messageSent = {
        keyId,
        keyFromMe: true,
        keyRemoteJid: poll.keyRemoteJid ?? chat,
        keyLid: poll.keyLid,
        messageType: 'pollUpdateMessage',
        content: {
          pollCreationMessageKey: { remoteJid: chat, fromMe: poll.keyFromMe, id: poll.keyId },
          vote: { pollId: poll.keyId, options, voter: self },
          senderTimestampMs: Date.now(),
        },
        messageTimestamp: Math.floor(Date.now() / 1000),
        instanceId: this.instance.id,
        device: 'web',
        isGroup: !!poll.isGroup,
      } as Partial<PrismType.Message>;
      if (await this.keepsMessages()) {
        const id = await this.saveMessage(messageSent as PrismType.Message);
        if (id) messageSent.id = id;
      }
      this.ws.send(this.instance.name, 'messages.upsert', messageSent);
      this.sendDataWebhook('messagesUpsert', messageSent).catch((error) =>
        this.logger.error(error),
      );
      return messageSent;
    } catch (error) {
      this.logger.error(error);
      throw new BadRequestException(error?.toString?.() ?? 'Could not vote');
    }
  }

  // Chat Controller
  /**
   * Bound a WhatsApp query that would otherwise inherit Baileys'
   * defaultQueryTimeoutMs (60s). Two of those back to back exceed the HTTP
   * budget of most callers, so the caller aborts and can no longer tell whether
   * its message was sent. The losing promise is left to settle on its own —
   * Baileys offers no cancellation — so its rejection is swallowed here rather
   * than surfacing as an unhandled rejection.
   */
  private async withLookupDeadline<T>(work: Promise<T>, label: string): Promise<T> {
    const parsed = Number.parseInt(process.env.NUMBER_LOOKUP_TIMEOUT_MS ?? '', 10);
    const timeoutMs = Number.isFinite(parsed) && parsed > 0 ? parsed : 15 * 1000;

    let timer: NodeJS.Timeout;
    work.catch(() => undefined);

    try {
      return await Promise.race([
        work,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error(`${label} timed out after ${timeoutMs}ms`)),
            timeoutMs,
          );
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Resolve the jid a message is actually delivered to.
   *
   * The existence lookup is an optimisation, not a requirement — WhatsApp accepts
   * a plain <number>@s.whatsapp.net. It used to run unbounded and uncached before
   * every send, and *any* failure, timeout included, was reported as "number not
   * on WhatsApp", so a slow USync killed sends to perfectly valid numbers.
   *
   * The distinction that matters: onWhatsApp filters out users it did not resolve
   * (Socket/socket.js -> `.filter(a => !!a.contact)`), so a completed query with
   * no entry IS the not-registered answer and still rejects. Only a query that
   * never completed — timeout, or a falsy USync result — falls through to the raw
   * jid and lets the send itself be the judge.
   */
  private async resolveRecipient(jid: string): Promise<string> {
    if (isJidGroup(jid) || isJidNewsletter(jid) || isLidUser(jid)) {
      return jid;
    }

    const cached = this.numberLookupCache.get<OnWhatsAppDto>(jid);
    if (cached) {
      return cached.jid || jid;
    }

    let list: { jid: string; exists: boolean }[] | undefined;
    try {
      list = await this.withLookupDeadline(
        this.client.onWhatsApp(jid),
        `onWhatsApp(${jid})`,
      );
    } catch (error) {
      this.logger.warn(
        `recipient lookup unavailable for ${jid}, sending to the raw jid: ${
          error?.message ?? error
        }`,
      );
      return jid;
    }

    if (!list) {
      // Baileys returns undefined when the USync itself yielded nothing. That is
      // "we could not ask", not "the number is absent" — do not reject on it.
      this.logger.warn(
        `recipient lookup returned no USync result for ${jid}, sending to the raw jid`,
      );
      return jid;
    }

    const result = list[0];
    if (!result?.exists) {
      throw new BadRequestException(new OnWhatsAppDto(false, jid));
    }

    this.numberLookupCache.set(jid, new OnWhatsAppDto(true, result.jid));
    return result.jid || jid;
  }

  public async whatsappNumber(data: WhatsAppNumberDto) {
    const onWhatsapp: OnWhatsAppDto[] = [];
    for await (const number of data.numbers) {
      const jid = this.createJid(number);
      if (isLidUser(jid)) {
        // `continue`: onWhatsApp explicitly rejects LIDs, so falling through to
        // the branch below only produced a bogus second entry for this number.
        onWhatsapp.push(new OnWhatsAppDto(true, '', jid));
        continue;
      }
      if (isJidGroup(jid)) {
        const group = await this.findGroup({ groupJid: jid }, 'inner');
        onWhatsapp.push(new OnWhatsAppDto(!!group?.id, group.id, '', group?.subject));
      } else if (jid.includes('@broadcast')) {
        onWhatsapp.push(new OnWhatsAppDto(true, jid));
      } else {
        try {
          const result = (await this.client.onWhatsApp(jid))[0];

          let lid: string | undefined;
          if (result?.exists) {
            const item = (await this.getLid(result.jid))[0];
            lid = item?.lid;
          }
          onWhatsapp.push(new OnWhatsAppDto(!!result.exists, result.jid, lid));
        } catch (error) {
          onWhatsapp.push(new OnWhatsAppDto(false, number));
        }
      }
    }

    return onWhatsapp;
  }

  public async getLid(...jids: string[]): Promise<{ id: string; lid: string }[]> {
    const q = new USyncQuery().withLIDProtocol().withContext('background');

    for (const jid of jids) {
      if (isLidUser(jid)) {
        continue;
      }

      q.withUser(new USyncUser().withId(jid));
    }

    if (q.users.length === 0) {
      return [];
    }

    const results = await this.client.executeUSyncQuery(q);
    if (results) {
      return results.list
        .filter((i) => !!i?.lid)
        .map(({ lid, id }) => ({ lid, id }) as { id: string; lid: string });
    }

    return [];
  }

  /**
   * @deprecated
   */
  public async markMessageAsRead(data: ReadMessageDto) {
    try {
      // Every chat type is read, not just groups and @lid: the old filter silently dropped
      // plain @s.whatsapp.net keys, so a 1:1 chat — the common case — was never marked read.
      // A group receipt names the sender, which WhatsApp needs to route it.
      const keys: proto.IMessageKey[] = data.readMessages.map((read) => ({
        remoteJid: read.remoteJid,
        fromMe: read.fromMe,
        id: read.id,
        participant: isJidGroup(read.remoteJid) ? read.participant : undefined,
      }));
      await this.client.readMessages(keys);
      return { message: 'Read messages', read: 'success' };
    } catch (error) {
      throw new InternalServerErrorException('Read messages fail', error.toString());
    }
  }

  public async deleteChat(chatId: string) {
    try {
      // Scoped to this instance: two instances can share a contact, and without the filter the
      // "last message" could be another instance's, sending that instance's key to WhatsApp.
      const lastMessage = await this.repository.message.findFirst({
        where: { instanceId: this.instance.id, keyRemoteJid: this.createJid(chatId) },
        orderBy: { messageTimestamp: 'desc' },
      });
      if (!lastMessage) {
        throw new Error('Chat not found');
      }

      await this.client.chatModify(
        {
          delete: true,
          lastMessages: [
            {
              key: {
                id: lastMessage.keyId,
                fromMe: lastMessage.keyFromMe,
                remoteJid: lastMessage.keyRemoteJid,
              },
              messageTimestamp: lastMessage.messageTimestamp,
            },
          ],
        },
        lastMessage.keyRemoteJid,
      );

      return { deletedAt: new Date(), chatId: lastMessage.keyRemoteJid };
    } catch (error) {
      throw new BadRequestException('Error while deleting chat', error?.message);
    }
  }

  public async readMessages(data: ReadMessageIdDto) {
    const keys: proto.IMessageKey[] = [];
    try {
      const messages = await this.repository.message.findMany({
        // Scoped to this instance so a caller cannot mark another instance's messages read.
        where: { id: { in: data.messageId }, instanceId: this.instance.id },
        select: {
          keyFromMe: true,
          keyId: true,
          keyRemoteJid: true,
          keyParticipant: true,
        },
      });

      for (const message of messages) {
        keys.push({
          remoteJid: message.keyRemoteJid,
          fromMe: message.keyFromMe,
          id: message.keyId,
          participant: message?.keyParticipant,
        });
      }
      await this.client.readMessages(keys);
      return { message: 'Read messages', read: 'success' };
    } catch (error) {
      throw new InternalServerErrorException('Read messages fail', error.toString());
    }
  }

  public async archiveChat(data: ArchiveChatDto) {
    try {
      data.lastMessage.messageTimestamp =
        data.lastMessage?.messageTimestamp ?? Date.now();
      await this.client.chatModify(
        {
          archive: data.archive,
          lastMessages: [data.lastMessage],
        },
        data.lastMessage.key.remoteJid,
      );

      return {
        chatId: data.lastMessage.key.remoteJid,
        archived: true,
      };
    } catch (error) {
      throw new InternalServerErrorException({
        archived: false,
        message: [
          'An error occurred while archiving the chat. Open a calling.',
          error.toString(),
        ],
      });
    }
  }

  public async deleteMessage(del: DeleteMessage) {
    try {
      const everyOne = del?.everyOne === 'true';
      // Either CodeChat's own row id or WhatsApp's message key id (what callers that only know
      // the WhatsApp message have), the same way editMessage looks messages up.
      const raw = String(del.id);
      const message = await this.repository.message.findFirst({
        where: {
          instanceId: this.instance.id,
          ...(/^\d+$/.test(raw)
            ? { OR: [{ id: Number.parseInt(raw) }, { keyId: raw }] }
            : { keyId: raw }),
        },
        orderBy: { id: 'desc' },
      });
      if (!message) {
        // Not something this number has: a 404, not a server error.
        throw { status: 404, error: 'Not Found', message: ['Message not found'] };
      }

      // "Delete for me" must stop here. It used to fall through to the revoke below, so a
      // delete meant to hide a message from this device removed it from the other person's
      // phone as well. deleteForMe is Baileys' app-state action for this; the old
      // `clear: { messages }` shape is not one it accepts.
      if (!everyOne) {
        await this.client.chatModify(
          {
            deleteForMe: {
              deleteMedia: false,
              key: {
                id: message.keyId,
                fromMe: message.keyFromMe,
                remoteJid: message.keyRemoteJid,
                participant: message?.keyParticipant,
              },
              timestamp: message.messageTimestamp,
            },
          },
          message.keyRemoteJid,
        );
        return { deletedAt: new Date(), message, everyOne: false };
      }

      await this.client.sendMessage(message.keyRemoteJid, {
        delete: {
          id: message.keyId,
          fromMe: message.keyFromMe,
          participant: message?.keyParticipant,
          remoteJid: message.keyRemoteJid,
        },
      });

      return { deletedAt: new Date(), message };
    } catch (error) {
      if (error?.status === 404) throw error;
      throw new InternalServerErrorException(
        'Error while deleting message for everyone',
        error?.toString(),
      );
    }
  }

  public async isMediaMessage(m: PrismType.Message) {
    let mediaMessage: any;
    let mediaType: string;

    try {
      const msg: proto.IWebMessageInfo = m?.content
        ? {
            key: {
              id: m.keyId,
              fromMe: m.keyFromMe,
              remoteJid: m.keyRemoteJid,
            },
            message: {
              [m.messageType]: m.content,
            },
          }
        : ((await this.getMessage(m, true)) as proto.IWebMessageInfo);

      if (msg?.message?.documentWithCaptionMessage) {
        msg.message.documentMessage =
          msg.message.documentWithCaptionMessage?.message?.documentMessage;
      }

      for (const subtype of MessageSubtype()) {
        if (msg?.message?.[subtype]) {
          msg.message = msg.message[subtype].message;
        }
      }

      for (const type of TypeMediaMessage()) {
        mediaMessage = msg?.message?.[type];
        if (mediaMessage) {
          mediaType = type;
          break;
        }
      }

      if (!mediaMessage) {
        return {};
      }

      // WhatsApp's own stickers carry a bare "https://a.whatsapp.net" url and the real
      // location in directPath. Baileys downloads from directPath on the url's host, and
      // that host doesn't serve media, so point it at the usual media host instead.
      if (
        mediaMessage.directPath &&
        typeof mediaMessage.url === 'string' &&
        !/^https?:\/\/[^/]+\/./.test(mediaMessage.url)
      ) {
        mediaMessage.url = `https://mmg.whatsapp.net${mediaMessage.directPath}`;
      }

      return { mediaMessage, mediaType, msg };
    } catch {
      return {};
    }
  }

  public async getMediaMessage(m: PrismType.Message, inner = false) {
    try {
      const { mediaMessage, mediaType, msg } = await this.isMediaMessage(m);

      if (!mediaMessage) {
        if (inner) {
          return;
        }
        throw new Error('The message is not of the media type');
      }

      if (typeof mediaMessage['mediaKey'] === 'object') {
        msg.message = JSON.parse(JSON.stringify(msg.message));
      }

      const stream = await downloadMediaMessage(
        { key: msg?.key, message: msg?.message },
        'stream',
        {},
        {
          logger: P({ level: 'silent' }) as any,
          reuploadRequest: this.client.updateMediaMessage,
        },
      );

      const ext = mime.extension(mediaMessage?.['mimetype']);

      const fileName =
        mediaMessage?.['fileName'] || `${msg.key.id}.${ext}` || `${ulid()}.${ext}`;

      return {
        mediaType,
        fileName,
        caption: mediaMessage?.['caption'],
        size: {
          fileLength: mediaMessage?.['fileLength'],
          height: mediaMessage?.['height'],
          width: mediaMessage?.['width'],
        },
        mimetype: mediaMessage?.['mimetype'],
        stream,
      };
    } catch (error) {
      this.logger.error(error);
      if (this.configService.get<Database>('DATABASE').DB_OPTIONS.ACTIVITY_LOGS) {
        this.repository.activityLogs
          .create({
            data: {
              type: 'error',
              context: WAStartupService.name,
              description: 'Error on get media message',
              content: [error?.message, JSON.stringify(error?.stack)],
              instanceId: this.instance.id,
            },
          })
          .catch((error) => this.logger.error(error));
      }
      if (inner) {
        return;
      }
      throw new BadRequestException(error.message);
    }
  }

  async getMediaUrl(messageId: number, expiry: number) {
    if (!s3Service.BUCKET?.ENABLE) {
      throw new BadRequestException('S3 is not enabled');
    }

    const media = await this.repository.media.findFirst({
      where: { messageId },
    });

    const mediaUrl = await s3Service.getObjectUrl(media.fileName, expiry);

    return { mediaUrl };
  }

  public async fetchContacts(query: Query<PrismType.Contact>) {
    return await this.repository.contact.findMany({
      where: {
        instanceId: this.instance.id,
        remoteJid: query.where?.remoteJid,
      },
    });
  }

  public async fetchMessages(query: Query<PrismType.Message>) {
    const where = {
      instanceId: this.instance.id,
      id: query?.where?.id,
      keyId: query?.where?.keyId,
      keyFromMe: query?.where?.keyFromMe,
      keyRemoteJid: query.where?.keyRemoteJid,
      device: query?.where?.device,
      messageType: query?.where?.messageType,
    };

    if (query?.where?.['messageStatus']) {
      where['MessageUpdate'] = {
        some: {
          status: query.where['messageStatus'],
        },
      };
    }

    const count = await this.repository.message.count({
      where,
    });

    if (!query?.offset) {
      query.offset = 50;
    }

    if (!query?.page) {
      query.page = 1;
    }

    const messages = await this.repository.message.findMany({
      where,
      orderBy: {
        messageTimestamp: 'desc',
      },
      skip: query.offset * (query?.page === 1 ? 0 : query?.page - 1),
      take: query.offset,
      select: {
        id: true,
        keyId: true,
        keyFromMe: true,
        keyRemoteJid: true,
        keyParticipant: true,
        pushName: true,
        messageType: true,
        content: true,
        messageTimestamp: true,
        instanceId: true,
        device: true,
        MessageUpdate: {
          select: {
            status: true,
            dateTime: true,
          },
        },
      },
    });

    return {
      messages: {
        total: count,
        pages: Math.ceil(count / query.offset),
        currentPage: query.page,
        records: messages.map((m) => ({ ...m, content: withoutPollSecret(m.content) })),
      },
    };
  }

  public async createChannel(name: string, description?: string) {
    const meta = await this.client.newsletterCreate(name, description);

    // newsletterCreate emits no Baileys events — save to Chat table manually so
    // fetchChannels picks it up immediately without waiting for a reconnect sync
    const existing = await this.repository.chat.findFirst({
      where: { instanceId: this.instance.id, remoteJid: meta.id },
    });
    if (existing) {
      await this.repository.chat.update({
        where: { id: existing.id },
        data: { content: meta as any },
      });
    } else {
      await this.repository.chat.create({
        data: { remoteJid: meta.id, instanceId: this.instance.id, content: meta as any },
      });
    }

    return meta;
  }

  /**
   * Strip a newsletter metadata blob down to the fields a webhook consumer reads.
   *
   * WhatsApp's newsletterMetadata response is mostly ballast for us: `preview` and
   * `picture` carry long direct_path strings, and `creation_time`, `handle`, `state`,
   * `mute`, and the `id`/`update_time` stamps on every name and description are never
   * looked at downstream. On a history sync that blob arrives once per followed
   * channel and is then JSON-stringified into Redis and parsed back out, so the waste
   * is paid several times over.
   *
   * The nested shape is kept exactly as-is rather than flattened. Consumers read
   * `thread_metadata.description.text`, `thread_metadata.subscribers_count`,
   * `thread_metadata.picture.direct_path`, `thread_metadata.verification` and
   * `thread_metadata.invite` with no flat fallback, so flattening here (the shape
   * `normalizeNewsletterMeta` produces for the fetchChannels REST response) would
   * silently blank those columns. Same shape, fewer keys, so old and new consumers
   * both keep working and this can deploy in either order.
   */
  private trimNewsletterMetaForWebhook(meta: any) {
    // Already flat, from parseNewsletterCreateResponse / createChannel. Nothing to
    // trim, and the flat keys are the ones a consumer falls back to.
    if (!meta || typeof meta !== 'object' || typeof meta.name === 'string') return meta;

    const tm = meta.thread_metadata;
    if (!tm) return meta;

    const thread_metadata: Record<string, any> = {};
    if (tm.name?.text != null) thread_metadata.name = { text: tm.name.text };
    if (tm.description?.text != null) thread_metadata.description = { text: tm.description.text };
    if (tm.subscribers_count != null) thread_metadata.subscribers_count = tm.subscribers_count;
    if (tm.picture?.direct_path != null) thread_metadata.picture = { direct_path: tm.picture.direct_path };
    if (tm.verification != null) thread_metadata.verification = tm.verification;
    if (tm.invite != null) thread_metadata.invite = tm.invite;

    const trimmed: Record<string, any> = { thread_metadata };
    // The only viewer_metadata field anyone reads. Dropping it does not error, it
    // makes every channel look role-less, which downstream treats as postable — a
    // silent permissions change rather than a visible failure. Always carry it.
    const role = meta.viewer_metadata?.role ?? meta.role;
    if (role != null) trimmed.viewer_metadata = { role };

    return trimmed;
  }

  private normalizeNewsletterMeta(meta: any) {
    if (!meta) return null;
    // Already flat (from parseNewsletterCreateResponse / createChannel)
    if (typeof meta.name === 'string') return meta;
    // Raw nested WA API response (from newsletterMetadata)
    if (meta.thread_metadata) {
      return {
        id: meta.id,
        name: meta.thread_metadata.name?.text ?? null,
        description: meta.thread_metadata.description?.text ?? null,
        invite: meta.thread_metadata.invite ?? null,
        subscribers: parseInt(meta.thread_metadata.subscribers_count || '0', 10),
        verification: meta.thread_metadata.verification ?? null,
        creation_time: parseInt(meta.thread_metadata.creation_time || '0', 10),
        picture: meta.thread_metadata.picture ?? null,
        state: meta.state ?? null,
        role: meta.viewer_metadata?.role ?? null,
        mute_state: meta.viewer_metadata?.mute ?? null,
      };
    }
    return null;
  }

  public async fetchChannels() {
    const chats = await this.repository.chat.findMany({
      where: { instanceId: this.instance.id, remoteJid: { contains: '@newsletter' } },
      distinct: ['remoteJid'],
      orderBy: { id: 'desc' },
    });

    const results: any[] = chats.map((chat) => ({
      chat,
      metadata: this.normalizeNewsletterMeta(chat.content as any),
    }));

    // Enrich a few per call and let repeated calls converge, rather than trying to
    // resolve a whole account at once. The two extremes both failed: an unthrottled
    // Promise.all over every channel is a burst WhatsApp rate-limits, so every lookup
    // returned null and the account looked empty; pacing them instead made this hot
    // path slow and long-lived, and the background prewarm it kicked off re-entered
    // here via the backend's cache clear. A small parallel batch is fast, cannot burst,
    // and reaches the same place after a few calls — anything already resolved costs
    // nothing, so the work shrinks each time.
    const pending = results.filter((r) => r.metadata === null).slice(0, FETCH_CHANNELS_MAX_LOOKUPS);
    if (pending.length > 0 && this.stateConnection.state === 'open') {
      await Promise.all(
        pending.map(async (entry) => {
          try {
            const meta = await this.client.newsletterMetadata('jid', entry.chat.remoteJid);
            if (meta) {
              await this.repository.chat
                .update({ where: { id: entry.chat.id }, data: { content: meta as any } })
                .catch(() => {});
              entry.metadata = this.normalizeNewsletterMeta(meta);
            }
          } catch { /* best-effort */ }
        }),
      );
    }

    const unresolved = results.filter((r) => r.metadata === null).length;
    if (unresolved > 0) {
      // Worth a line: consumers see "fewer channels than expected", never "some could
      // not be read", and the two used to be indistinguishable from the outside.
      this.logger.warn(
        `fetchChannels: ${unresolved}/${results.length} channels could not be enriched`,
      );
    }

    return results
      .filter((r) => r.metadata !== null)
      .map((r) => ({ ...r.chat, metadata: r.metadata }));
  }

  public async fetchChats(type?: string) {
    const where = { instanceId: this.instance.id };
    // type=group used to share the 1:1 filter, so asking for groups returned people.
    // 1:1 chats can be keyed by phone jid or, on newer accounts, by @lid.
    if (type === 'group') {
      where['remoteJid'] = { endsWith: '@g.us' };
    } else if (type === 'chats') {
      where['OR'] = [
        { remoteJid: { endsWith: '@s.whatsapp.net' } },
        { remoteJid: { endsWith: '@lid' } },
      ];
    }
    return await this.repository.chat.findMany({ where });
  }

  public async addChannelsByJid(channels: string[]) {
    const results = [];
    for (const channel of channels) {
      // Every reconnect makes the backend replay this user's channels here, so on a
      // fleet-wide reconnect this runs for every instance at once — each iteration
      // being a live WhatsApp query. Un-paced, that is the burst that gets the
      // socket dropped (405/428), which forces another reconnect, which replays the
      // channels again. prewarmChannels already paces itself for exactly this
      // reason; this path is the same work reached a different way, so it uses the
      // same gap, and it stops the moment the socket is no longer open rather than
      // hammering a connection that is already on its way down.
      if (this.stateConnection.state !== 'open') {
        results.push({ channel, status: 'skipped_disconnected' });
        continue;
      }
      if (results.length > 0) {
        await delay(ADD_CHANNEL_PER_CALL_DELAY_MS);
      }

      // Detect if it's a JID or an invite code
      const isJid = channel.includes('@newsletter');
      const type: 'jid' | 'invite' = isJid ? 'jid' : 'invite';
      const key = isJid ? channel : channel;
      try {
        const meta = await this.client.newsletterMetadata(type, key);
        if (meta) {
          const remoteJid = (meta as any).id;
          const existing = await this.repository.chat.findFirst({
            where: { instanceId: this.instance.id, remoteJid },
          });
          if (existing) {
            await this.repository.chat.update({
              where: { id: existing.id },
              data: { content: meta as any },
            });
          } else {
            await this.repository.chat.create({
              data: { remoteJid, instanceId: this.instance.id, content: meta as any },
            });
          }
          results.push({ jid: remoteJid, status: 'ok' });
        } else {
          results.push({ channel, status: 'not_found' });
        }
      } catch {
        results.push({ channel, status: 'error' });
      }
    }
    return results;
  }

  public async prewarmChannels() {
    if (this.prewarmActive) {
      return { started: false, reason: 'already running' };
    }

    const chats = await this.repository.chat.findMany({
      where: { instanceId: this.instance.id, remoteJid: { contains: '@newsletter' } },
      select: { remoteJid: true },
      distinct: ['remoteJid'],
    });
    const jids = chats.map((c) => c.remoteJid);
    if (jids.length === 0) {
      return { started: false, total: 0 };
    }

    // Run in the background so the HTTP request returns immediately.
    // Throttled: small gap between each channel + a pause every batch, so a
    // large account (thousands of channels) won't spike CPU/network or trip
    // WhatsApp rate limits.
    this.prewarmActive = true;
    const BATCH = 50;
    const PER_CALL_DELAY_MS = 150;
    const PER_BATCH_PAUSE_MS = 2000;

    (async () => {
      let done = 0;
      try {
        for (let i = 0; i < jids.length; i++) {
          if (this.stateConnection.state !== 'open') break; // stop if disconnected
          try {
            await this.enrichOneNewsletter(jids[i]);
          } catch { /* best-effort */ }
          done++;
          await delay(PER_CALL_DELAY_MS);
          if ((i + 1) % BATCH === 0) {
            this.logger.info(`prewarmChannels progress: ${done}/${jids.length}`);
            await delay(PER_BATCH_PAUSE_MS);
          }
        }
        this.logger.info(`prewarmChannels finished: ${done}/${jids.length}`);
      } finally {
        this.prewarmActive = false;
      }
    })();

    return { started: true, total: jids.length };
  }

  /**
   * Asks the phone for up to `count` messages of a chat older than the one named, and waits for
   * its answer (the on-demand history sync this request starts, matched by its request id).
   * Answers in the shape messages.upsert sends. The phone must be online; an answer that doesn't
   * come within the wait is an empty list (`timedOut`).
   */
  public async fetchHistory(data: FetchHistoryDto) {
    if (!this.client?.user?.id) throw new BadRequestException('The instance is not connected');
    // Asked of the phone under the id WhatsApp keeps the chat by (a private id for many businesses).
    const ids = await this.chatIdsOf(data.jid);
    const jid = ids.chatJid;
    // No message given: the newest one known in this chat, sent back too (the caller hasn't it).
    let anchorRaw: PrismType.Message | null = null;
    if (!data.oldestId) {
      const anchor = await this.newestKnownMessage(jid);
      if (!anchor) return { messages: [], timedOut: false, noAnchor: true };
      anchorRaw = anchor.raw;
      data = {
        ...data,
        oldestId: anchor.key.id,
        oldestFromMe: Boolean(anchor.key.fromMe),
        oldestTimestamp: anchor.at * 1000,
      };
    }
    // The message counted back from names its sender like the rest (a private id → their number).
    if (anchorRaw && !anchorRaw.keyFromMe) {
      const sender = anchorRaw.keyParticipantLid || anchorRaw.keyParticipant || '';
      if (sender.endsWith('@lid') && !anchorRaw.keyParticipant?.endsWith('@s.whatsapp.net')) {
        const pn = await Promise.resolve(this.lidToPn(jidNormalizedUser(sender))).catch(() => null);
        anchorRaw = { ...anchorRaw, keyParticipantLid: jidNormalizedUser(sender), ...(pn ? { keyParticipant: jidNormalizedUser(pn) } : {}) };
      }
    }
    const result = await this.requestHistory(data, jid);
    return anchorRaw ? { ...result, messages: [anchorRaw, ...result.messages] } : result;
  }

  /**
   * The newest message known in a chat: seen live since start, else the one it was paired with
   * (a group notice like "X added Y" counts: it has an id WhatsApp can count back from, but isn't
   * sent back as a message).
   */
  private async newestKnownMessage(
    jid: string,
  ): Promise<{ key: WAMessage['key']; at: number; raw: PrismType.Message | null } | null> {
    const live = this.lastGroupMessage.get(jid);
    if (live?.key?.id) return live;
    const chat = await this.repository.chat.findFirst({
      where: { remoteJid: jid, instanceId: this.instance.id },
      select: { content: true },
    });
    const content = (chat?.content ?? {}) as {
      slLastMessage?: { key?: WAMessage['key']; at?: number; raw?: PrismType.Message | null };
      messages?: { message?: WAMessage }[];
    };
    const candidates: { key: WAMessage['key']; at: number; raw: PrismType.Message | null }[] = [];
    // The newest seen live before a restart, saved on the chat row.
    const saved = content.slLastMessage;
    if (saved?.key?.id) candidates.push({ key: saved.key, at: Number(saved.at ?? 0), raw: saved.raw ?? null });
    // The one it was paired with.
    for (const m of content.messages ?? []) {
      const msg = m?.message;
      if (!msg?.key?.id) continue;
      candidates.push({
        key: msg.key,
        at: Number(msg.messageTimestamp ?? 0),
        raw: msg.message ? this.historyRaw(msg) : null,
      });
    }
    candidates.sort((a, b) => b.at - a.at);
    return candidates[0] ?? null;
  }


  private async requestHistory(data: FetchHistoryDto, jid: string) {
    const count = Math.min(Math.max(data.count ?? 30, 1), 50);
    return await new Promise<{ messages: PrismType.Message[]; timedOut: boolean }>((resolve, reject) => {
      let requestId: string | undefined;
      const early: BaileysEventMap['messaging-history.set'][] = [];
      const finish = (payload: { messages: PrismType.Message[]; timedOut: boolean }) => {
        clearTimeout(timer);
        this.client?.ev.off('messaging-history.set', onSet);
        resolve(payload);
      };
      // Ours: an on-demand answer naming this request, or (the phone doesn't always name it)
      // one carrying this chat's messages. An answer for another request is left alone.
      const take = (set: BaileysEventMap['messaging-history.set']) => {
        if (set.syncType !== proto.HistorySync.HistorySyncType.ON_DEMAND) return false;
        const named = Boolean(requestId && set.peerDataRequestSessionId === requestId);
        const mine = (set.messages ?? []).filter(
          (m) =>
            m.key?.remoteJid === jid &&
            (m.message || GROUP_NOTICES.has(proto.WebMessageInfo.StubType[m.messageStubType as number] ?? '')),
        );
        if (!named && !mine.length) return false;
        // Who sent each: the answer carries members' names and their numbers for private ids.
        const names = new Map<string, string>();
        for (const ct of (set.contacts ?? []) as any[]) {
          const name = ct?.notify || ct?.name || ct?.verifiedName;
          if (!name) continue;
          for (const id of [ct.id, ct.lid, ct.phoneNumber]) if (id) names.set(jidNormalizedUser(id), name);
        }
        const pnOf = new Map(
          (set.lidPnMappings ?? [])
            .filter((m) => m?.lid && m?.pn)
            .map((m) => [jidNormalizedUser(m.lid), jidNormalizedUser(m.pn)] as const),
        );
        void (async () => {
          const messages: PrismType.Message[] = [];
          for (const m of mine) {
            await this.withGroupNotice(m, pnOf);
            const raw = this.historyRaw(m);
            if (!raw) continue;
            await this.withSender(raw, m, names, pnOf);
            await this.withVoterNumbers(raw, pnOf);
            messages.push(raw);
          }
          await this.namesFromContacts(messages);
          await this.withEdits(messages);
          // Kept like any other history (with poll secrets); sent on without them.
          if (await this.keepsMessages()) await this.syncMessage(messages).catch(() => undefined);
          finish({
            messages: messages.map((r) => ({ ...r, content: withoutPollSecret(r.content) })),
            timedOut: false,
          });
        })();
        return true;
      };
      // Answers can arrive before the request's id is known: held until it is.
      const onSet = (set: BaileysEventMap['messaging-history.set']) => {
        if (!requestId) early.push(set);
        else take(set);
      };
      const waitMs = Math.min(Math.max(data.waitMs ?? 20_000, 1_000), 25_000);
      const timer = setTimeout(() => finish({ messages: [], timedOut: true }), waitMs);
      this.client.ev.on('messaging-history.set', onSet);
      this.client
        .fetchMessageHistory(
          count,
          { remoteJid: jid, fromMe: Boolean(data.oldestFromMe), id: data.oldestId },
          // WhatsApp reads this field (named "…TimestampMs") as seconds, as whatsmeow sends it.
          historySeconds(data.oldestTimestamp),
        )
        .then((id) => {
          requestId = id;
          for (const set of early.splice(0)) if (take(set)) return;
        })
        .catch((error) => {
          clearTimeout(timer);
          this.client?.ev.off('messaging-history.set', onSet);
          reject(new BadRequestException(error?.message ?? 'Could not ask the phone for older messages'));
        });
    });
  }

  /**
   * A history message's sender as messages.upsert names them: their number (from a private id,
   * through the answer's own mapping or this instance's) and the name they go by.
   */
  private async withSender(
    raw: PrismType.Message,
    m: WAMessage,
    names: Map<string, string>,
    pnOf: Map<string, string>,
  ): Promise<void> {
    if (m.key.fromMe) return;
    const participant = m.key.participant || m.participant || raw.keyParticipant || '';
    if (!participant) return;
    const id = jidNormalizedUser(participant);
    let pn = id.endsWith('@s.whatsapp.net') ? id : null;
    if (!pn && id.endsWith('@lid')) {
      pn = pnOf.get(id) ?? null;
      if (!pn) {
        const found = await Promise.resolve(this.lidToPn(id)).catch(() => null);
        pn = found ? jidNormalizedUser(found) : null;
      }
      raw.keyParticipantLid = id;
    }
    if (pn) raw.keyParticipant = pn;
    if (!raw.pushName) raw.pushName = names.get(id) || (pn ? names.get(pn) : undefined) || null;
  }

  /**
   * Senders the answer didn't name: the name this number's contacts have for them (people it has
   * talked to or saved), in one read.
   */
  private async namesFromContacts(messages: PrismType.Message[]): Promise<void> {
    const unnamed = messages.filter((m) => !m.pushName && m.keyParticipant?.endsWith('@s.whatsapp.net'));
    if (!unnamed.length) return;
    const jids = [...new Set(unnamed.map((m) => m.keyParticipant as string))];
    const contacts = await this.repository.contact
      .findMany({ where: { instanceId: this.instance.id, remoteJid: { in: jids } }, select: { remoteJid: true, pushName: true } })
      .catch(() => []);
    const nameOf = new Map(
      contacts
        // A contact without a name has its id standing in for one.
        .filter((c) => c.pushName && c.pushName !== c.remoteJid && !/^\+?\d+$/.test(c.pushName))
        .map((c) => [c.remoteJid, c.pushName as string]),
    );
    for (const m of unnamed) m.pushName = nameOf.get(m.keyParticipant as string) ?? null;
  }

  /**
   * A history message's content as messages.upsert keeps it: plain text as { text }, and for a
   * poll its secret (so votes cast later can be read) and the votes WhatsApp sent with it
   * (`votesAggregate`: each option with who chose it).
   */
  /**
   * A group's notice (someone added, removed, left, made admin; its name, description or picture
   * changed) as a message of its own, `groupNoticeMessage`, so it's kept and sent on like any other.
   * WhatsApp sends these with no content, only a type and its details; members as their numbers
   * where known (else their private ids).
   */
  private async withGroupNotice(m: WAMessage, pnOf?: Map<string, string>): Promise<void> {
    if (!m || m.message || !m.messageStubType || !isJidGroup(m.key?.remoteJid)) return;
    const stub = proto.WebMessageInfo.StubType[m.messageStubType as number];
    if (!stub || !GROUP_NOTICES.has(stub)) return;
    const params: unknown[] = [];
    for (const p of m.messageStubParameters ?? []) {
      let v: unknown = p;
      try {
        const parsed = JSON.parse(p);
        if (parsed && typeof parsed === 'object') v = parsed;
      } catch {
        // Plain text: a new name, description, or a member's id in older notices.
      }
      if (typeof v === 'string' && /@(s\.whatsapp\.net|c\.us|lid)$/.test(v)) v = { id: v };
      if (v && typeof v === 'object' && typeof (v as { id?: unknown }).id === 'string') {
        const o = v as { id: string; phoneNumber?: string; lid?: string };
        const id = jidNormalizedUser(o.id);
        let phone = id.endsWith('@s.whatsapp.net') ? id : o.phoneNumber ? jidNormalizedUser(o.phoneNumber) : null;
        const lid = id.endsWith('@lid') ? id : o.lid ? jidNormalizedUser(o.lid) : null;
        if (!phone && lid) {
          const pn = pnOf?.get(lid) ?? (await Promise.resolve(this.lidToPn(lid)).catch(() => null));
          phone = pn ? jidNormalizedUser(pn) : null;
        }
        params.push({ phone, lid });
      } else params.push(v);
    }
    m.message = { groupNoticeMessage: { stub, params } } as any;
  }

  private historyContent(m: WAMessage, messageType: string): PrismType.Prisma.JsonValue {
    const inner = m.message?.[messageType];
    const content: Record<string, unknown> =
      typeof inner === 'string' ? { text: inner } : { ...((toJsonValue(inner) as Record<string, unknown>) ?? {}) };
    // A message that can be edited keeps its secret, so its edits can be read.
    if (EDITED_FIELD[messageType]) {
      const secret = messageSecretOf(m);
      if (secret) content[POLL_SECRET_KEY] = secret;
    }
    if (isPollType(messageType)) {
      const secret = pollSecretOf(m.message);
      if (secret) content[POLL_SECRET_KEY] = secret;
      if (m.pollUpdates?.length) {
        try {
          content.votesAggregate = getAggregateVotesInPollMessage(
            { message: m.message, pollUpdates: m.pollUpdates },
            this.ownVoteJids().pn ?? undefined,
          ).map((v) => ({ name: v.name, voters: v.voters }));
        } catch {
          // Votes that can't be counted are left to the phone.
        }
      }
    }
    // Reactions given before this device saw the message come attached to it, not as messages of
    // their own: kept with it, or they'd be lost.
    const reactions = (m.reactions ?? [])
      .filter((r) => typeof r?.text === 'string' && r.text)
      .map((r) => ({
        text: r.text,
        fromMe: Boolean(r.key?.fromMe),
        // In a group the reactor is the participant; the chat's id names them only in a 1:1 chat.
        by: r.key?.participant || (r.key?.fromMe || isJidGroup(r.key?.remoteJid) ? null : r.key?.remoteJid) || null,
        at: Number(r.senderTimestampMs ?? 0) || null,
      }));
    if (reactions.length) content.historyReactions = reactions;
    // Likewise a pin on it (or its undoing), with when and for how long: the latest one.
    const pins: { unpin: boolean; at: number; durationSecs: number | null }[] = [];
    const pinOf = (type: unknown, at: unknown, secs: unknown) => {
      const kind = Number(type);
      const ms = Number(at ?? 0);
      if ((kind === 1 || kind === 2) && ms > 0) pins.push({ unpin: kind === 2, at: ms, durationSecs: Number(secs ?? 0) || null });
    };
    const inChat = (m as any).pinInChat;
    if (inChat) pinOf(inChat.type, inChat.senderTimestampMs ?? inChat.serverTimestampMs, inChat.messageAddOnContextInfo?.messageAddOnDurationInSecs);
    for (const a of ((m as any).messageAddOns ?? []) as any[]) {
      const pin = a?.messageAddOn?.pinInChatMessage;
      if (pin) pinOf(pin.type, a.senderTimestampMs ?? pin.senderTimestampMs ?? a.serverTimestampMs, a.addOnContextInfo?.messageAddOnDurationInSecs);
    }
    if (pins.length) content.historyPin = pins.sort((x, y) => y.at - x.at)[0];
    return toJsonValue(content);
  }

  /**
   * A history poll's voters as their numbers where known (votes come keyed by private id): the
   * answer's own mapping, else this instance's.
   */
  private async withVoterNumbers(raw: PrismType.Message, pnOf: Map<string, string>): Promise<void> {
    const content = raw.content as {
      votesAggregate?: { name?: string; voters?: string[] }[];
      historyReactions?: { by?: string | null }[];
    } | null;
    // Who reacted, likewise.
    for (const r of content?.historyReactions ?? []) {
      if (!r.by) continue;
      const id = jidNormalizedUser(r.by);
      if (!id.endsWith('@lid')) {
        r.by = id;
        continue;
      }
      const pn = pnOf.get(id) ?? (await Promise.resolve(this.lidToPn(id)).catch(() => null));
      r.by = pn ? jidNormalizedUser(pn) : id;
    }
    if (!content?.votesAggregate?.length) return;
    for (const option of content.votesAggregate) {
      const voters: string[] = [];
      for (const v of option.voters ?? []) {
        const id = jidNormalizedUser(v);
        if (!id.endsWith('@lid')) {
          voters.push(id);
          continue;
        }
        let pn = pnOf.get(id) ?? null;
        if (!pn) {
          const found = await Promise.resolve(this.lidToPn(id)).catch(() => null);
          pn = found ? jidNormalizedUser(found) : null;
        }
        voters.push(pn ?? id);
      }
      option.voters = voters;
    }
  }

  /** One history message in messages.upsert's shape, or null for one without content. */
  private historyRaw(m: WAMessage): PrismType.Message | null {
    const messageType = getContentType(m.message);
    if (
      !messageType ||
      (m.message?.protocolMessage && !isProtocolEdit(m.message.protocolMessage)) ||
      m.message?.senderKeyDistributionMessage
    )
      return null;
    let timestamp: unknown = m.messageTimestamp;
    // A message read back from the stored chat has its time as text ("1780413192").
    if (typeof timestamp === 'string' && /^\d+$/.test(timestamp)) {
      timestamp = Number(timestamp);
    } else if (timestamp && typeof timestamp === 'object' && typeof (timestamp as any).toNumber === 'function') {
      timestamp = (timestamp as any).toNumber();
    } else if (timestamp && typeof timestamp === 'object' && 'low' in (timestamp as any)) {
      timestamp = Number((timestamp as any).low) || 0;
    } else if (typeof timestamp !== 'number') {
      timestamp = 0;
    }
    const user = getJidUser(m.key);
    const group = getUserGroup(m.key, m?.participant);
    return {
      keyId: m.key.id,
      keyFromMe: m.key.fromMe,
      pushName: m?.pushName || null,
      keyRemoteJid: user?.jid,
      keyLid: user?.lid,
      keyParticipant: group?.jid,
      keyParticipantLid: group?.lid,
      messageType,
      content: this.historyContent(m, messageType),
      messageTimestamp: timestamp as number,
      instanceId: this.instance.id,
      device: getDevice(m.key.id),
      isGroup: isJidGroup(m.key.remoteJid),
    } as PrismType.Message;
  }

  public async rejectCall(data: RejectCallDto) {
    try {
      await this.client.rejectCall(data.callId, data.callFrom);
      return {
        call: data,
        rejected: true,
        status: 'rejected',
      };
    } catch (error) {
      throw new InternalServerErrorException(
        'Failed to reject a call',
        error?.toString(),
      );
    }
  }

  public async assertSessions(chats: string[]) {
    if (!Array.isArray(chats) || chats.length === 0) {
      throw new BadRequestException('Empty or invalid array');
    }
    try {
      await this.client.assertSessions(
        chats.map((c) => this.createJid(c)),
        true,
      );
      return { message: 'Session asserted' };
    } catch (error) {
      throw new InternalServerErrorException('Error asserting session', error.toString());
    }
  }

  // Group
  public async createGroup(create: CreateGroupDto) {
    try {
      const participants = create.participants.map((p) => this.createJid(p));
      const { id } = await this.client.groupCreate(create.subject, participants);
      if (create?.description) {
        await this.client.groupUpdateDescription(id, create.description);
      }

      const group = await this.client.groupMetadata(id);

      return { groupMetadata: group };
    } catch (error) {
      this.logger.error(error);
      throw new InternalServerErrorException('Error creating group', error.toString());
    }
  }

  public async updateGroupPicture(picture: GroupPictureDto) {
    try {
      let pic: WAMediaUpload;
      if (isURL(picture.image)) {
        pic = (await axios.get(picture.image, { responseType: 'arraybuffer' })).data;
      } else if (isBase64(picture.image)) {
        pic = Buffer.from(picture.image, 'base64');
      } else {
        throw new BadRequestException('"profilePicture" must be a url or a base64');
      }
      await this.client.updateProfilePicture(picture.groupJid, pic);

      return { update: 'success' };
    } catch (error) {
      throw new InternalServerErrorException('Error creating group', error.toString());
    }
  }

  public async findGroup(id: GroupJid, reply: 'inner' | 'out' = 'out') {
    try {
      return await this.client.groupMetadata(id.groupJid);
    } catch (error) {
      if (reply === 'inner') {
        return;
      }
      throw new BadRequestException('Error fetching group', error.toString());
    }
  }

  public async findAllGroups() {
    try {
      return await this.client.groupFetchAllParticipating();
    } catch (error) {
      throw new BadRequestException('Error searching all groups', error.toString());
    }
  }

  public async invitationCode(id: GroupJid) {
    try {
      const code = await this.client.groupInviteCode(id.groupJid);
      return { inviteUrl: `https://chat.whatsapp.com/${code}`, inviteCode: code };
    } catch (error) {
      throw new BadRequestException('No invite code', error.toString());
    }
  }

  public async revokeInvitationCode(id: GroupJid) {
    try {
      const inviteCode = await this.client.groupRevokeInvite(id.groupJid);
      return { revoked: true, inviteCode };
    } catch (error) {
      throw new BadRequestException('Revoke error', error.toString());
    }
  }

  public async findParticipants(id: GroupJid) {
    try {
      const participants = (await this.client.groupMetadata(id.groupJid)).participants;
      // Enriched with the same sources fetchAllGroups uses. Raw group metadata
      // carries no display names, so returning it unchanged would show bare
      // numbers — and, worse, a caller that stores this would overwrite names
      // the full sync had already resolved.
      return { participants: await this.withParticipantNames(participants) };
    } catch (error) {
      throw new BadRequestException('No participants', error.toString());
    }
  }

  /**
   * Attaches a display name to each participant.
   *
   * Group metadata identifies members by jid alone. Names come from the synced
   * contact store, falling back to whatever Baileys holds in memory (`name`,
   * then the `notify` push-name). Null when no source knows them — the caller
   * shows the number instead.
   *
   * Only the jids in this group are read. The first version selected every contact row for the
   * instance and then discarded all but a handful — a full scan of a table that reaches tens of
   * thousands of rows on an active account. That was affordable in fetchAllGroups, which pays it
   * once for every group at a time and runs on a ten-minute throttle, but findParticipants is on
   * the participant-webhook path: one call per member joining or leaving, several groups at a
   * time, each one re-reading the whole table. It starved the Postgres pool, which slowed the
   * responses, which let more webhook-driven calls pile up on top — and group handling that had
   * been fine before this enrichment started timing out. `@@index([instanceId, remoteJid])` turns
   * the scoped form into an index lookup bounded by the size of the group.
   */
  private async withParticipantNames<T extends { id: string }>(participants: T[]) {
    // Exactly the keys the lookup below uses, so scoping cannot change which names resolve.
    const jids = [
      ...new Set(
        participants
          .map((p) => (p as any).phoneNumber ?? p.id)
          .filter((jid): jid is string => typeof jid === 'string' && jid.length > 0),
      ),
    ];

    // Chunked so a 2,000-member group does not become a single 2,000-term IN clause.
    const CHUNK = 500;
    const nameMap = new Map<string, string | null>();
    for (let i = 0; i < jids.length; i += CHUNK) {
      const contacts = await this.repository.contact.findMany({
        where: { instanceId: this.instance.id, remoteJid: { in: jids.slice(i, i + CHUNK) } },
        select: { remoteJid: true, pushName: true },
      });
      for (const c of contacts) nameMap.set(c.remoteJid, c.pushName);
    }

    return participants.map((p) => {
      const jid = (p as any).phoneNumber ?? p.id;
      const inMemory = (this.client as any).contacts?.[jid];
      return {
        ...p,
        name: nameMap.get(jid) ?? inMemory?.name ?? inMemory?.notify ?? null,
      };
    });
  }

  public async updateGParticipant(update: GroupUpdateParticipantDto) {
    try {
      const participants = update.participants.map((p) => this.createJid(p));
      const updateParticipants = await this.client.groupParticipantsUpdate(
        update.groupJid,
        participants,
        update.action,
      );
      return { updateParticipants: updateParticipants };
    } catch (error) {
      throw new BadRequestException('Error updating participants', error.toString());
    }
  }

  public async leaveGroup(id: GroupJid) {
    try {
      await this.client.groupLeave(id.groupJid);
      return { groupJid: id.groupJid, leave: true };
    } catch (error) {
      throw new BadRequestException('Unable to leave the group', error.toString());
    }
  }
}

/**
 * A video's length, size and a small JPEG still, read with ffmpeg. Whatever can't be read is left
 * out (the post still goes; WhatsApp just shows no length or preview).
 */
async function probeVideo(buf: Buffer): Promise<{ seconds?: number; width?: number; height?: number; thumbnail?: Buffer }> {
  const { spawn } = await import('child_process');
  const { writeFile, readFile, unlink } = await import('fs/promises');
  const { tmpdir } = await import('os');
  const { join } = await import('path');
  const tag = `${Date.now()}-${Math.random().toString(36).slice(2)}`;
  const inPath = join(tmpdir(), `nlv-${tag}.mp4`);
  const thumbPath = join(tmpdir(), `nlv-${tag}.jpg`);
  const out: { seconds?: number; width?: number; height?: number; thumbnail?: Buffer } = {};
  try {
    await writeFile(inPath, buf);
    const stderr = await new Promise<string>((resolve) => {
      let err = '';
      const ff = spawn('ffmpeg', ['-hide_banner', '-y', '-i', inPath, '-ss', '0.5', '-frames:v', '1', '-vf', 'scale=320:-2', thumbPath]);
      ff.stderr.on('data', (d) => (err += d.toString()));
      ff.on('close', () => resolve(err));
      ff.on('error', () => resolve(err));
    });
    const d = /Duration: (\d+):(\d+):(\d+(?:\.\d+)?)/.exec(stderr);
    if (d) out.seconds = Math.max(1, Math.round(+d[1] * 3600 + +d[2] * 60 + +d[3]));
    const v = /Video:.*?(\d{2,5})x(\d{2,5})/.exec(stderr);
    if (v) {
      // A phone's portrait video is stored landscape with a rotation: report it as it plays.
      const turned = /rotation of -?(90|270)(\.0+)? degrees/.test(stderr) || /rotate\s*:\s*(90|270)\b/.test(stderr);
      out.width = +(turned ? v[2] : v[1]);
      out.height = +(turned ? v[1] : v[2]);
    }
    out.thumbnail = await readFile(thumbPath).catch(() => undefined);
    if (!out.thumbnail) {
      // Shorter than half a second: no frame there, take the first one.
      await new Promise<void>((resolve) => {
        const ff = spawn('ffmpeg', ['-hide_banner', '-y', '-i', inPath, '-frames:v', '1', '-vf', 'scale=320:-2', thumbPath]);
        ff.on('close', () => resolve());
        ff.on('error', () => resolve());
      });
      out.thumbnail = await readFile(thumbPath).catch(() => undefined);
    }
  } catch {
    /* no ffmpeg or an unreadable file: post without the extras */
  } finally {
    await unlink(inPath).catch(() => undefined);
    await unlink(thumbPath).catch(() => undefined);
  }
  return out;
}

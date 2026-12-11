/**
 * ┌──────────────────────────────────────────────────────────────────────────────┐
 * │ @author jrCleber                                                             │
 * │ @filename validate.schema.ts                                                 │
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
 * │ @constant isNotEmpty @constant instanceNameSchema                            │
 * │ @constant optionsSchema @constant numberDefinition                           │
 * │ @constant textMessageSchema @constant mediaMessageSchema                     │
 * │ @constant locationMessageSchema @constant mediaFileMessageSchema             │
 * │ @constant contactMessageSchema @constant reactionMessageSchema               │
 * │ @constant whatsappNumberSchema @constant readMessageSchema                   │
 * │ @constant archiveChatSchema @constant deleteMessageSchema                    │
 * │ @constant contactValidateSchema @constant profilePictureSchema               │
 * │ @constant messageValidateSchema @constant mediaUrlSchema                     │
 * │ @constant createGroupSchema @constant groupJidSchema                         │
 * │ @constant updateParticipantsSchema @constant updateGroupPicture              │
 * │ @constant webhookSchema @constant oldTokenSchema                             │
 * │ @constant audioMessageSchema @constant mediaUrlSchema                        │
 * ├──────────────────────────────────────────────────────────────────────────────┤
 * │ @important                                                                   │
 * │ For any future changes to the code in this file, it is recommended to        │
 * │ contain, together with the modification, the information of the developer    │
 * │ who changed it and the date of modification.                                 │
 * └──────────────────────────────────────────────────────────────────────────────┘
 */

import { JSONSchema7, JSONSchema7Definition } from 'json-schema';
import { ulid } from 'ulid';

const isNotEmpty = (...propertyNames: string[]): JSONSchema7 => {
  const properties = {};
  propertyNames.forEach(
    (property) =>
      (properties[property] = {
        minLength: 1,
        description: `The "${property}" cannot be empty`,
      }),
  );
  return {
    if: {
      propertyNames: {
        enum: [...propertyNames],
      },
    },
    then: { properties },
  };
};

// Instance Schema
export const instanceNameSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    instanceName: { type: 'string', minLength: 1 },
    description: { type: 'string', minLength: 1 },
  },
  ...isNotEmpty('instanceName'),
};

export const oldTokenSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    oldToken: { type: 'string' },
  },
  required: ['oldToken'],
  ...isNotEmpty('oldToken'),
};

// Send Message Schema
const optionsSchema: JSONSchema7 = {
  properties: {
    delay: {
      type: 'integer',
      description: 'Enter a value in milliseconds',
    },
    presence: {
      type: 'string',
      enum: ['unavailable', 'available', 'composing', 'recording', 'paused'],
    },
    quotedMessageId: { type: 'integer', description: 'Enter the message id' },
    quotedMessage: { type: 'object', description: 'Enter the message object' },
    messageId: { type: 'string', description: 'Set your own id for the message.' },
    convertAudio: { type: 'boolean', description: 'Convert audio to ogg' },
  },
};

const numberDefinition: JSONSchema7Definition = {
  type: 'string',
  pattern: '^\\d+[\\.@\\w-]+',
  description: 'Invalid format',
};

export const textMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    textMessage: {
      type: 'object',
      properties: {
        text: { type: 'string' },
      },
      required: ['text'],
      ...isNotEmpty('text'),
    },
  },
  required: ['textMessage', 'number'],
};

export const mediaMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    mediaMessage: {
      type: 'object',
      properties: {
        mediatype: {
          type: 'string',
          enum: ['image', 'document', 'video', 'audio', 'sticker'],
        },
        media: { type: 'string' },
        fileName: { type: 'string' },
        caption: { type: 'string' },
      },
      required: ['mediatype', 'media'],
      ...isNotEmpty('fileName', 'caption', 'media'),
    },
  },
  required: ['mediaMessage', 'number'],
};

export const mediaFileMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    caption: { type: 'string' },
    mediatype: {
      type: 'string',
      enum: ['image', 'document', 'video', 'audio', 'sticker'],
    },
    presence: { type: 'string', enum: ['composing', 'recording'] },
    delay: { type: 'string' },
  },
  required: ['mediatype', 'number'],
  ...isNotEmpty('caption', 'mediatype', 'number', 'delay', 'presence'),
};

export const audioMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    audioMessage: {
      type: 'object',
      properties: {
        audio: { type: 'string' },
      },
      required: ['audio'],
      ...isNotEmpty('audio'),
    },
  },
  required: ['audioMessage', 'number'],
};

export const audioFileMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    delay: { type: 'string' },
  },
  required: ['number'],
  ...isNotEmpty('delay'),
};

export const locationMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    locationMessage: {
      type: 'object',
      properties: {
        latitude: { type: 'number' },
        longitude: { type: 'number' },
        name: { type: 'string' },
        address: { type: 'string' },
      },
      required: ['latitude', 'longitude'],
      ...isNotEmpty('name', 'address'),
    },
  },
  required: ['number', 'locationMessage'],
};

export const buttonsMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    buttonsMessage: {
      type: 'object',
      properties: {
        thumbnailUrl: { type: 'string' },
        title: { type: 'string' },
        description: { type: 'string' },
        footer: { type: 'string' },
        buttons: {
          type: 'array',
          items: {
            type: 'object',
            properties: {
              type: {
                type: 'string',
                enum: ['reply', 'copy', 'url', 'call'],
              },
              displayText: { type: 'string' },
              id: { type: 'string' },
              url: { type: 'string' },
              phoneNumber: { type: 'string' },
            },
            required: ['type', 'displayText'],
            ...isNotEmpty('id', 'url', 'phoneNumber'),
          },
        },
      },
      required: ['title', 'buttons'],
      ...isNotEmpty('thumbnailUrl', 'footer', 'description'),
    },
  },
  required: ['number', 'buttonsMessage'],
};

export const listMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    listMessage: {
      type: 'object',
      properties: {
        thumbnailUrl: { type: 'string' },
        title: { type: 'string' },
        description: { type: 'string' },
        footer: { type: 'string' },
        sections: {
          type: 'array',
          items: {
            type: 'object',
            properties: {
              buttonText: { type: 'string' },
              list: {
                type: 'array',
                properties: {
                  title: { type: 'string' },
                  rows: {
                    type: 'array',
                    items: {
                      type: 'object',
                      properties: {
                        header: { type: 'string' },
                        title: { type: 'string' },
                        description: { type: 'string' },
                        id: { type: 'string' },
                      },
                      required: ['title'],
                      ...isNotEmpty('header', 'description', 'id'),
                    },
                  },
                },
                required: ['title', 'rows'],
              },
            },
            required: ['buttonText', 'list'],
          },
        },
      },
      required: ['title', 'sections'],
      ...isNotEmpty('thumbnailUrl', 'footer', 'description'),
    },
  },
  required: ['number', 'listMessage'],
};

export const listMessageLegacySchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    listMessage: {
      type: 'object',
      properties: {
        title: { type: 'string' },
        description: { type: 'string' },
        footer: { type: 'string' },
        buttonText: { type: 'string' },
        sections: {
          type: 'array',
          items: {
            type: 'object',
            properties: {
              title: { type: 'string' },
              rows: {
                type: 'array',
                items: {
                  type: 'object',
                  properties: {
                    title: { type: 'string' },
                    descriprion: { type: 'string' },
                    rowId: { type: 'string' },
                  },
                  required: ['title'],
                },
              },
            },
            required: ['title', 'rows'],
          },
        },
      },
      required: ['title', 'sections'],
      ...isNotEmpty('footer', 'description', 'buttonText'),
    },
  },
  required: ['number', 'listMessage'],
};

export const contactMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    contactMessage: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          fullName: { type: 'string' },
          wuid: {
            type: 'string',
            minLength: 10,
            pattern: '\\d+',
            description: '"wuid" must be a numeric string',
          },
          phoneNumber: { type: 'string', minLength: 10 },
        },
        required: ['fullName', 'wuid', 'phoneNumber'],
        ...isNotEmpty('fullName'),
      },
      minItems: 1,
      uniqueItems: true,
    },
  },
  required: ['number', 'contactMessage'],
};

export const reactionMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    reactionMessage: {
      type: 'object',
      properties: {
        key: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            remoteJid: { type: 'string' },
            fromMe: { type: 'boolean', enum: [true, false] },
          },
          required: ['id', 'remoteJid', 'fromMe'],
          ...isNotEmpty('id', 'remoteJid'),
        },
        // An empty reaction removes the one sent before, as in WhatsApp itself.
        reaction: { type: 'string' },
      },
      required: ['key', 'reaction'],
    },
  },
  required: ['reactionMessage'],
};

export const sendLinkSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    linkMessage: {
      type: 'object',
      properties: {
        text: { type: 'string' },
        link: { type: 'string' },
        description: { type: 'string' },
        title: { type: 'string' },
        thumbnailUrl: { type: 'string' },
      },
      required: ['link'],
      ...isNotEmpty('text', 'link', 'description', 'title', 'thumbnailUrl'),
    },
  },
  required: ['linkMessage', 'number'],
};

export const pollMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    pollMessage: {
      type: 'object',
      properties: {
        name: { type: 'string' },
        values: {
          type: 'array',
          items: { type: 'string', minLength: 1 },
          minItems: 2,
          maxItems: 12,
        },
        selectableCount: {
          type: 'integer',
          minimum: 0,
          description: '0 = unlimited (allow multiple answers), N = select up to N options',
        },
      },
      required: ['name', 'values'],
      ...isNotEmpty('name'),
    },
  },
  required: ['pollMessage', 'number'],
};

export const quizMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    quizMessage: {
      type: 'object',
      properties: {
        name: { type: 'string' },
        values: {
          type: 'array',
          items: { type: 'string', minLength: 1 },
          minItems: 2,
          maxItems: 12,
        },
        correctAnswer: {
          type: 'string',
          description: 'Must exactly match one of the values',
        },
      },
      required: ['name', 'values', 'correctAnswer'],
      ...isNotEmpty('name', 'correctAnswer'),
    },
  },
  required: ['quizMessage', 'number'],
};

export const eventMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    eventMessage: {
      type: 'object',
      properties: {
        name: { type: 'string' },
        description: { type: 'string' },
        startDate: { type: 'string', description: 'ISO 8601 date string' },
        endDate: { type: 'string', description: 'ISO 8601 date string' },
        location: { type: 'string', description: 'Location text shown on the event' },
        call: {
          type: 'string',
          enum: ['audio', 'video'],
          description: 'WhatsApp call link toggle — auto-generates the call link when set',
        },
        hasReminder: { type: 'boolean', description: 'Enable reminder for the event' },
        reminderOffsetSec: {
          type: 'integer',
          minimum: 0,
          description: 'Seconds before event to remind — e.g. 3600 = 1 hour before',
        },
        extraGuestsAllowed: {
          type: 'boolean',
          description: 'Allow participants to bring one additional guest',
        },
        isCancelled: { type: 'boolean', description: 'Cancel the event' },
      },
      required: ['name', 'startDate'],
      ...isNotEmpty('name', 'startDate'),
    },
  },
  required: ['eventMessage', 'number'],
};

export const stickerMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    options: { ...optionsSchema },
    stickerMessage: {
      type: 'object',
      properties: {
        sticker: { type: 'string' },
      },
      required: ['sticker'],
      ...isNotEmpty('sticker'),
    },
  },
  required: ['stickerMessage', 'number'],
};

// Chat Schema
export const whatsappNumberSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    numbers: {
      type: 'array',
      minItems: 1,
      uniqueItems: true,
      items: {
        type: 'string',
        pattern: '^\\d+',
        description: '"numbers" must be an array of numeric strings',
      },
    },
  },
};

export const readMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    readMessages: {
      type: 'array',
      minItems: 1,
      uniqueItems: true,
      items: {
        properties: {
          id: { type: 'string' },
          fromMe: { type: 'boolean', enum: [true, false] },
          remoteJid: { type: 'string' },
          participant: { type: 'string' },
        },
        required: ['id', 'fromMe', 'remoteJid'],
        ...isNotEmpty('id', 'remoteJid'),
      },
    },
  },
  required: ['readMessages'],
};

export const readMessageForIdSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    ids: {
      type: 'array',
      minItems: 1,
      uniqueItems: true,
      items: {
        type: 'integer',
      },
    },
  },
  required: ['ids'],
};

export const updatePresenceSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    presence: {
      type: 'string',
      enum: ['unavailable', 'available', 'composing', 'recording', 'paused'],
    },
    number: { ...numberDefinition },
  },
  required: ['presence'],
};

export const fetchPresenceSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    // How long to wait for WhatsApp's first push on a cache miss. Silence is a
    // normal answer (contact hides presence), so this bounds the request.
    waitMs: { type: 'integer', minimum: 0, maximum: 15000 },
  },
  required: ['number'],
  ...isNotEmpty('number'),
};

export const fetchGroupPresenceSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    // The group's jid.
    number: { ...numberDefinition },
  },
  required: ['number'],
  ...isNotEmpty('number'),
};

export const watchPresenceSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { ...numberDefinition },
    // Caller-owned id (e.g. the scheduled message id) — re-registering the same
    // id refreshes the watch instead of creating a second trigger.
    watchId: { type: 'string', minLength: 1, maxLength: 128 },
    ttlSeconds: { type: 'integer', minimum: 60, maximum: 604800 },
    requireTyping: { type: 'boolean' },
    fireIfAlreadyOnline: { type: 'boolean', enum: [true, false] },
    // ms epoch. The watch is registered now but stays deaf until this moment —
    // "when they come online, but not before Monday 9am".
    notBefore: { type: 'integer', minimum: 0 },
  },
  required: ['number', 'watchId'],
  ...isNotEmpty('number', 'watchId'),
};

export const unwatchPresenceSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    watchId: { type: 'string', minLength: 1, maxLength: 128 },
    number: { ...numberDefinition },
  },
  anyOf: [{ required: ['watchId'] }, { required: ['number'] }],
};

export const archiveChatSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    lastMessage: {
      type: 'object',
      properties: {
        key: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            remoteJid: { type: 'string' },
            fromMe: { type: 'boolean', enum: [true, false] },
          },
          required: ['id', 'fromMe', 'remoteJid'],
          ...isNotEmpty('id', 'remoteJid'),
        },
        messageTimestamp: { type: 'integer', minLength: 1 },
      },
      required: ['key'],
      ...isNotEmpty('messageTimestamp'),
    },
    archive: { type: 'boolean', enum: [true, false] },
  },
  required: ['lastMessage', 'archive'],
};

export const deleteMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    // CodeChat's row id, or WhatsApp's message key id.
    id: { type: 'string', minLength: 1 },
  },
  required: ['id'],
  ...isNotEmpty('id'),
};

export const contactValidateSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    where: {
      type: 'object',
      properties: {
        remoteJid: { type: 'string', minLength: 1 },
      },
      ...isNotEmpty('remoteJid', 'id', 'pushName'),
    },
  },
};

export const profilePictureSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    number: { type: 'string' },
  },
  ...isNotEmpty('number'),
};

export const rejectCallSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    callId: { type: 'string' },
    callFrom: { type: 'string' },
  },
  ...isNotEmpty('callId', 'callFrom'),
  required: ['callId', 'callFrom'],
};

export const warehouseSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: { enabled: { type: 'boolean' } },
  required: ['enabled'],
};

export const chatHistorySchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    jid: { type: 'string' },
    before: { type: 'integer', minimum: 1 },
    limit: { type: 'integer', minimum: 1, maximum: 500 },
  },
  ...isNotEmpty('jid'),
  required: ['jid'],
};

export const messagesSinceSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    since: { type: 'integer', minimum: 0 },
    after: {
      type: 'object',
      properties: { at: { type: 'integer' }, id: { type: 'integer' } },
      required: ['at', 'id'],
    },
    limit: { type: 'integer', minimum: 1, maximum: 500 },
  },
  required: ['since'],
};

export const fetchHistorySchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    jid: { type: 'string' },
    oldestId: { type: 'string' },
    oldestFromMe: { type: 'boolean' },
    oldestTimestamp: { type: 'integer', minimum: 1 },
    count: { type: 'integer', minimum: 1, maximum: 50 },
    waitMs: { type: 'integer', minimum: 1000, maximum: 25000 },
  },
  ...isNotEmpty('jid'),
  required: ['jid'],
};

export const messageValidateSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    where: {
      type: 'object',
      properties: {
        id: { type: 'integer', minLength: 1 },
        keyId: { type: 'string', minLength: 1 },
        keyRemoteJid: { type: 'string', minLength: 1 },
        messageType: { type: 'string', minLength: 1 },
        device: { type: 'string', minLength: 1 },
        keyFromMe: { type: 'boolean', enum: [true, false] },
        messageStatus: {
          type: 'string',
          enum: ['PENDING', 'DELIVERY_ACK', 'READ', 'PLAYED'],
        },
      },
      ...isNotEmpty(
        'id',
        'keyId',
        'keyRemoteJid',
        'messageType',
        'messageStatus',
        'device',
      ),
    },
    offset: { type: 'integer' },
    page: { type: 'integer' },
    sort: { type: 'string', enum: ['asc', 'desc'] },
  },
};

export const mediaUrlSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    id: { type: 'string', pattern: '\\d+', minLength: 1 },
  },
  required: ['id'],
  ...isNotEmpty('id'),
};

export const forwardMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    id: { type: 'string', minLength: 1 },
    to: { type: 'array', minItems: 1, maxItems: 5, uniqueItems: true, items: { type: 'string', minLength: 1 } },
  },
  required: ['id', 'to'],
};

export const pinMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    id: { type: 'string', minLength: 1 },
    pin: { type: 'boolean' },
    time: { type: 'integer', enum: [86400, 604800, 2592000] },
  },
  required: ['id', 'pin'],
};

export const pollVoteSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    id: { type: 'string', minLength: 1 },
    // Our whole choice; empty takes the vote back. Checked against the poll itself on send.
    options: { type: 'array', uniqueItems: true, items: { type: 'string', minLength: 1 } },
  },
  required: ['id', 'options'],
  ...isNotEmpty('id'),
};

export const editMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    // Which message: without it the lookup below matched any message of the instance.
    id: { type: 'string', minLength: 1 },
    text: { type: 'string' },
  },
  required: ['id', 'text'],
  ...isNotEmpty('id', 'text'),
};

export const editEventSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    id: { type: 'string', minLength: 1 },
    event: {
      type: 'object',
      properties: {
        name: { type: 'string' },
        description: { type: 'string' },
        startTime: { type: 'integer', minimum: 1, description: 'Unix seconds' },
        endTime: { type: ['integer', 'null'], minimum: 1, description: 'Unix seconds; null drops it' },
        location: { type: ['string', 'null'] },
        joinLink: { type: ['string', 'null'] },
        call: { type: 'string', enum: ['audio', 'video', 'none'] },
        isCanceled: { type: 'boolean' },
      },
    },
  },
  required: ['id', 'event'],
  ...isNotEmpty('id'),
};

export const contactActivitySchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    // Phone digits or jids (`@s.whatsapp.net` or `@lid`); others are ignored.
    jids: {
      type: 'array',
      minItems: 1,
      maxItems: 2000,
      items: { type: 'string', minLength: 1, maxLength: 100 },
    },
    // Also say how much of this number's past the index holds (see historyCoverage).
    coverage: { type: 'boolean' },
  },
  required: ['jids'],
};

// Group Schema
export const createGroupSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    subject: { type: 'string' },
    description: { type: 'string' },
    profilePicture: { type: 'string' },
    participants: {
      type: 'array',
      minItems: 1,
      uniqueItems: true,
      items: {
        type: 'string',
        minLength: 10,
        pattern: '\\d+',
        description: '"participants" must be an array of numeric strings',
      },
    },
  },
  required: ['subject', 'participants'],
  ...isNotEmpty('subject', 'description', 'profilePicture'),
};

export const groupJidSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    groupJid: { type: 'string', pattern: '^[\\d-]+@g.us$' },
  },
  required: ['groupJid'],
  ...isNotEmpty('groupJid'),
};

export const updateParticipantsSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    groupJid: { type: 'string' },
    action: {
      type: 'string',
      enum: ['add', 'remove', 'promote', 'demote'],
    },
    participants: {
      type: 'array',
      minItems: 1,
      uniqueItems: true,
      items: {
        type: 'string',
        minLength: 10,
        pattern: '\\d+',
        description: '"participants" must be an array of numeric strings',
      },
    },
  },
  required: ['groupJid', 'action', 'participants'],
  ...isNotEmpty('groupJid', 'action'),
};

export const updateGroupPicture: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    groupJid: { type: 'string' },
    image: { type: 'string' },
  },
  required: ['groupJid', 'image'],
  ...isNotEmpty('groupJid', 'image'),
};

// Webhook Schema
export const webhookSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    url: { type: 'string' },
    enabled: { type: 'boolean', enum: [true, false] },
    events: {
      type: 'object',
      properties: {
        qrcodeUpdated: { type: 'boolean', enum: [true, false] },
        messagesSet: { type: 'boolean', enum: [true, false] },
        messagesUpsert: { type: 'boolean', enum: [true, false] },
        messagesUpdated: { type: 'boolean', enum: [true, false] },
        sendMessage: { type: 'boolean', enum: [true, false] },
        contactsSet: { type: 'boolean', enum: [true, false] },
        contactsUpsert: { type: 'boolean', enum: [true, false] },
        contactsUpdated: { type: 'boolean', enum: [true, false] },
        chatsSet: { type: 'boolean', enum: [true, false] },
        chatsUpsert: { type: 'boolean', enum: [true, false] },
        chatsUpdated: { type: 'boolean', enum: [true, false] },
        chatsDeleted: { type: 'boolean', enum: [true, false] },
        presenceUpdated: { type: 'boolean', enum: [true, false] },
        presenceOnline: { type: 'boolean', enum: [true, false] },
        presenceWatchExpired: { type: 'boolean', enum: [true, false] },
        groupsUpsert: { type: 'boolean', enum: [true, false] },
        groupsUpdated: { type: 'boolean', enum: [true, false] },
        groupsParticipantsUpdated: { type: 'boolean', enum: [true, false] },
        connectionUpdated: { type: 'boolean', enum: [true, false] },
        statusInstance: { type: 'boolean', enum: [true, false] },
        refreshToken: { type: 'boolean', enum: [true, false] },
        callUpsert: { type: 'boolean', enum: [true, false] },
        labelsAssociation: { type: 'boolean', enum: [true, false] },
        labelsEdit: { type: 'boolean', enum: [true, false] },
      },
    },
  },
  required: ['url', 'enabled'],
  ...isNotEmpty('url'),
};

// MinIO Schema
export const s3MediaSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    id: { type: 'integer' },
    type: { type: 'string' },
    messageId: { type: 'integer' },
  },
  ...isNotEmpty('id', 'type', 'messageId'),
};

export const s3MediaUrlSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    id: { type: 'string', pattern: '\\d+', minLength: 1 },
    expiry: { type: 'string', pattern: '\\d+', minLength: 1 },
  },
  ...isNotEmpty('id'),
  required: ['id'],
};

// Typebot Schema
export const typebotSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    publicId: { type: 'string' },
    typebotUrl: { type: 'string' },
    enabled: { type: 'boolean', enum: [true, false] },
  },
  required: ['publicId', 'typebotUrl', 'enabled'],
  ...isNotEmpty('publicId', 'typebotUrl', 'enabled'),
};

export const typebotUpdateSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    publicId: { type: 'string' },
    typebotUrl: { type: 'string' },
    enabled: { type: 'boolean', enum: [true, false] },
  },
  ...isNotEmpty('publicId', 'typebotUrl', 'enabled'),
};

export const typebotUpdateSessionSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    sessionId: { type: 'string' },
    action: { type: 'string', enum: ['open', 'closed', 'paused'] },
  },
  required: ['sessionId', 'action'],
  ...isNotEmpty('sessionId', 'action'),
};

export const typebotFindSessionSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    sessionId: { type: 'string' },
    remoteJid: { type: 'string' },
    action: { type: 'string', enum: ['open', 'closed', 'paused'] },
  },
  ...isNotEmpty('sessionId', 'action', 'remoteJid'),
};

export const statusMessageSchema: JSONSchema7 = {
  $id: ulid(),
  type: 'object',
  properties: {
    type: { type: 'string', enum: ['text', 'image', 'video'] },
    text: { type: 'string', maxLength: 700 },
    media: { type: 'string' },
    caption: { type: 'string', maxLength: 1024 },
    backgroundColor: { type: 'string', pattern: '^#[0-9a-fA-F]{6}$' },
    font: { type: 'integer', minimum: 0, maximum: 9 },
    audience: { type: 'string', enum: ['contacts', 'selected'] },
    viewers: { type: 'array', items: { type: 'string' }, maxItems: 5000 },
    deleteKeyId: { type: 'string' },
    dryRun: { type: 'boolean' },
  },
  required: ['type'],
};

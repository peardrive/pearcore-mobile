import { EventEmitter } from 'node:events';
import { createChild } from '../logger.js';
import * as EVENTS from '../constants/events.constants.js';
import * as MESSAGES from '../constants/messages.constants.js';
import { calculateMessageSize } from '../utils/general.utils.js';
import { hex } from '../utils/crypto.utils.js';
import { parseJSON } from '../utils/parsers.utils.js';
import { FrameTypes } from './multiplexer.manager.js';
import {
    createRejectionForMessage,
    createRejectionMessage,
    validateBaseMessage,
    verifyMessageSignature
} from '../utils/protocol.utils.js';
import { pushMessageToHistory } from '../utils/message.utils.js';

const logger = createChild('MessageManager');

// the type is the first field of every message this library writes (createBaseMessage): read without parsing
const CONTROL_TYPES = new Set([EVENTS.SpaceHashList, EVENTS.SpaceSync]);
const TYPE_AT_START = /^\s*\{\s*"type"\s*:\s*"([A-Za-z]{1,40})"/;
function isControlFrame(raw) {
    const m = TYPE_AT_START.exec(raw.length > 96 ? raw.slice(0, 96) : raw);
    return !!m && CONTROL_TYPES.has(m[1]);
}

export class MessageManager {
    constructor(emitter, managers) {
        this.sessionManager = managers.sessionManager;
        this.throttleManager = managers.throttleManager;
        this.socketManager = managers.socketManager;
        this.muxManager = managers.muxManager;

        this.protocolHandlers = new Map();
        this.emitter = emitter;

        // messages a handler refused while they were being handled (see handleIncomingMessage)
        this.refused = new WeakSet();
    }

    get db() {
        return this.sessionManager.getDatabase().db;
    }

    get messageConfig() {
        return this.sessionManager.getMessageConfig();
    }

    get credentials() {
        return this.sessionManager.getCredentials();
    }

    setProtocolMap(protocols) {
        this.protocolHandlers = new Map();
        for (const { type, handler } of protocols) {
            this.protocolHandlers.set(type, handler);
        }
    }

    /**
     * Sends a message to a socket and optionally records it for event tracking
     * @param {Object} message - The message object to send
     * @param {any} socket - The socket connection to send the message to
     */
    async sendMessageToSocket(message, socket) {
        try {
            // update the throttler to avoid duplicates in the future
            this.throttleManager.updateByMessage(message);

            if (this.messageConfig.recordMessagesForEvents.includes(message.type)) {
                const { publicKey } = this.credentials;

                await pushMessageToHistory(this.db, {
                    message: message,
                    senderPublicKey: publicKey
                });
            }

            const messageStr = JSON.stringify(message);
            await this.muxManager.send(socket, messageStr, FrameTypes.JSON);
        } catch (error) {
            logger.warn('Failed to send message to socket', {
                message: message,
                error: error
            });
        }
    }

    /**
     * Send rejection message to connected socket
     * @param {Object} socket - Hyperswarm socket connection
     * @param {Object} message - The original message to reject
     * @param {String} reason - The specific reason for rejection
     * @returns {Promise<void>} Resolves when rejection message has been sent to the socket
     */
    async reject(socket, message, reason) {
        if (message && typeof message === 'object') this.refused.add(message);

        const rejection = await createRejectionForMessage({
            message: message,
            reason: reason,
            publicKey: this.credentials.publicKey,
            secretKey: this.credentials.secretKey
        });

        await this.sendMessageToSocket(rejection, socket);
    }

    async broadcastMessageToSockets(message, sockets) {
        if (sockets.length === 0) return [];
        const promises = sockets.map(socket => this.sendMessageToSocket(message, socket));
        const result = await Promise.allSettled(promises);

        return result.map((result, index) => {
            let peerInfo;

            try {
                peerInfo = this.socketManager.getPeerInfoBySocket(sockets[index]);
            } catch (error) {
                peerInfo = { publicKey: 'unkown', topics: [] };
            }

            return {
                publicKey: peerInfo.publicKey,
                topics: peerInfo.topics,
                status: result.status,
                reason: result.reason
            };

        });
    }

    /**
     * Processes incoming messages with validation and routing to appropriate handlers.
     * @param {Socket} socket - Socket connection initialized by Hyperswarm
     * @param {Buffer} raw - Message context
     * @param {Object} info - Additional information from node (derived from Hyperswarm connection).
     */
    async handleIncomingMessage(socket, raw, info) {
        raw = raw.toString('utf8');

        const publicKey = hex(info.publicKey);
        logger.debug('Handling incomming message', {
            senderPublicKey: publicKey
        })

        this.throttleManager.updateByFrequency(publicKey);

        // A quarantine stops a flood; it must not lose what is said once. The two messages that carry
        // which spaces a peer follows and what a space's record is are never said again by themselves:
        // the owner of a space sends its record when it changes and when it hears a peer's topic list,
        // and a peer says its topic list when it changes. Dropped in a quarantine second, a device that
        // was let in stayed "waiting" until it was restarted (field, 2026-12-07). They are few by
        // nature, so they pass, a handful a second for each peer; everything else is dropped as before.
        if (this.throttleManager.shouldBeThrottledByFrequency(publicKey) &&
            !(isControlFrame(raw) && this.throttleManager.allowControl(publicKey))) {
            // PearDrive patch (Oct 23 2026): no request lost in silence: a drop is never invisible
            const dropped = this.throttleManager.noteDropped(publicKey);
            if (dropped === 1 || dropped % 100 === 0) logger.warn('Message dropped: sender is throttled', { senderPublicKey: publicKey, dropped });
            if (this.messageConfig.allowThrottleRejection) {
                const rejection = await createRejectionMessage({
                    reason: MESSAGES.MESSAGE_RATE_LIMIT_EXCEEDED,
                    publicKey: this.credentials.publicKey,
                    secretKey: this.credentials.secretKey
                });

                await this.sendMessageToSocket(rejection, socket);
            }

            return;
        }

        if (calculateMessageSize(raw) > this.messageConfig.rawLimitSize) {
            const rejection = await createRejectionMessage({
                reason: MESSAGES.EXCEED_SIZE_MESSAGE,
                publicKey: this.credentials.publicKey,
                secretKey: this.credentials.secretKey
            });

            await this.sendMessageToSocket(rejection, socket);
            return;
        }

        const message = parseJSON(raw);
        if (!message) {
            const rejection = await createRejectionMessage({
                reason: MESSAGES.BAD_JSON_MESSAGE,
                publicKey: this.credentials.publicKey,
                secretKey: this.credentials.secretKey
            });

            await this.sendMessageToSocket(rejection, socket);
            return;
        }

        const { isValid: messageIsValid, reason } = validateBaseMessage(message);
        if (!messageIsValid) {
            const rejection = await createRejectionMessage({
                reason: reason,
                publicKey: this.credentials.publicKey,
                secretKey: this.credentials.secretKey
            });

            await this.sendMessageToSocket(rejection, socket);
            return;
        }

        const signatureIsValid = await verifyMessageSignature(message);
        if (!signatureIsValid) {
            await this.reject(socket, message, MESSAGES.BAD_SIGNATURE_MESSAGE);
            return;
        }

        if (this.throttleManager.messageIsDuplicated(message)) {
            if (this.messageConfig.allowThrottleRejection) {
                await this.reject(socket, message, MESSAGES.MESSAGE_IS_DUPLICATED);
            }

            return;
        }

        this.throttleManager.updateByMessage(message);

        if (this.messageConfig.recordMessagesForEvents.includes(message.type)) {
            const { publicKey } = this.credentials;

            await pushMessageToHistory(this.db, {
                message: message,
                senderPublicKey: publicKey
            });
        }

        const handler = this.protocolHandlers.get(message.type);
        if (handler) {
            try {
                this.emitter.emit(EVENTS.General, { message, publicKey })
                await handler.handle(socket, message, info);
            }
            catch (error) {
                logger.error('Handler failed', {
                    handlerType: message.type,
                    message: message,
                    error: error
                });

                console.error(error);
                await this.reject(socket, message, MESSAGES.INTERNAL_ERROR_MESSAGE);
            }
        }
        else {
            await this.reject(socket, message, MESSAGES.NO_HANDLER_MESSAGE);
        }

        // A message refused is not a message seen. The nonce was recorded above, before the handler
        // decided anything, and a refusal changes nothing here: so the same message must be able to
        // arrive again and be taken once the reason for the refusal is gone. A space's record carries a
        // nonce made from its content, so the record is the same message every time it is sent: a
        // device that refused it once ("space is not found": its link was not saved yet; "peer is not
        // subscribed": the topic list had not arrived) then dropped every later copy as a duplicate
        // and could not join until it was restarted (field, 2026-12-07). Only the mark this call made
        // is taken back: a message refused before this point never reaches here.
        if (this.refused.has(message)) {
            this.refused.delete(message);
            this.throttleManager.forgetMessage(message);
        }
    }
}
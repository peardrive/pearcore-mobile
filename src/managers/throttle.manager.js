import { now } from "../utils/general.utils.js";
import { getNonces } from "../utils/message.utils.js";
import { MAX_CONTROL_IN_QUARANTINE } from "../constants/messages.constants.js";

export class ThrottleManager {
    constructor(emitter, managers) {
        this.sessionManager = managers.sessionManager;

        this.messageNonceRecord = new Set();
        this.frequencyRecord = new Map();
        this.quarantine = new Map();

        // PearDrive patch (Oct 23 2026): no request lost in silence. The counter was reset once,
        // a second after start, and never again: every 100th message from a peer put it in
        // quarantine for good. A window per peer, restarted by arrival time — no timer.
        this.windowStart = new Map(); // publicKey -> ms the current one-second window began
        this.dropped = new Map();     // publicKey -> messages dropped while quarantined
        this.control = new Map();     // publicKey -> { began, count }: control messages let through a quarantine
        this.controlPerSecond = MAX_CONTROL_IN_QUARANTINE;
        this.exempt = null;           // (publicKey) => true for peers the app admitted
    }

    get db() {
        return this.sessionManager.getDatabase().db;
    }

    get MAX_FREQUENCY_THROTTLE() {
        return this.sessionManager.getMessageConfig().frequencyThrottle;
    }

    get MAX_QUARANTINE_TIME() {
        return this.sessionManager.getMessageConfig().maxQuarantineTime;
    }

    /**
     * Load all messages from database (to avoid duplications).
     * @returns {Promise<void>} Resolves when all records loads into the memory.
     */
    async load() {
        const nonces = await getNonces(this.db);
        for (const nonce of nonces) {
            this.messageNonceRecord.add(nonce);
        }
    }

    addToQuarantine(publicKey) {
        this.quarantine.set(publicKey, now());
    }

    isQuarantined(publicKey) {
        return this.quarantine.has(publicKey);
    }

    removeFromQuarantine(publicKey) {
        this.quarantine.delete(publicKey);
    }

    shouldExitQuarantine(publicKey) {
        const timestamp = this.quarantine.get(publicKey);
        return now() - timestamp > this.MAX_QUARANTINE_TIME;
    }

    /**
     * Adds message into memory to avoid duplication afterward.
     * @param {Object} message - The protocol message.
     */
    updateByMessage(message) {
        this.messageNonceRecord.add(message.nonce);
    }

    /**
     * Takes a message's mark back: it was refused, so it has not been seen (MessageManager).
     * @param {Object} message - The protocol message.
     */
    forgetMessage(message) {
        this.messageNonceRecord.delete(message.nonce);
    }

    /**
     * May one more control message (a topic list, a space's record) from this peer pass its
     * quarantine? A small number a second for each peer, so the door is not a way around the throttle.
     * @param {String} publicKey - 64 character hex string as publicKey
     */
    allowControl(publicKey) {
        const t = now();
        let c = this.control.get(publicKey);
        if (!c || t - c.began >= 1000) { c = { began: t, count: 0 }; this.control.set(publicKey, c); }
        if (c.count >= this.controlPerSecond) return false;
        c.count += 1;
        return true;
    }

    /**
     * Increments the frequence counter for publicKey by one.
     * @param {String} publicKey - 64 character hex string as publicKey
     */
    updateByFrequency(publicKey) {
        if (this.isExempt(publicKey)) return;
        const t = now();
        const began = this.windowStart.get(publicKey);
        if (began === undefined || t - began >= 1000) {
            this.windowStart.set(publicKey, t);
            this.frequencyRecord.set(publicKey, 0);
        }

        if (this.isQuarantined(publicKey)) {
            if (this.shouldExitQuarantine(publicKey)) {
                this.removeFromQuarantine(publicKey);
            }

            else {
                // avoid incrementing the frequency
                return;
            }
        }

        const count = this.frequencyRecord.get(publicKey) || 0;

        if (count + 1 > this.MAX_FREQUENCY_THROTTLE) {
            this.addToQuarantine(publicKey);
            this.frequencyRecord.set(publicKey, 0); //reset
        }

        else { this.frequencyRecord.set(publicKey, count + 1); }
    }

    /**
     * Checks if the message has already been recorded.
     * @param {Object} message - The protocol message. 
     */
    messageIsDuplicated(message) {
        return this.messageNonceRecord.has(message.nonce);
    }

    /**
     * Check if the publicKey should be throttled by the frequency of messages.
     * @param {String} publicKey - 64 character hex string as publicKey.
     */
    isExempt(publicKey) {
        try { return !!this.exempt?.(publicKey); } catch { return false; }
    }

    /** A message from a quarantined peer was dropped: count it (the snapshot shows it). */
    noteDropped(publicKey) {
        const n = (this.dropped.get(publicKey) || 0) + 1;
        this.dropped.set(publicKey, n);
        return n;
    }

    shouldBeThrottledByFrequency(publicKey) {
        if (this.isExempt(publicKey)) return false;
        return this.isQuarantined(publicKey) && !this.shouldExitQuarantine(publicKey);
    }

    getSnapShot() {
        const snapshot = {};
        for (const [peer, callFrequency] of this.frequencyRecord.entries()) {            
            snapshot[peer] = {
                count: callFrequency,
                isThrottled: this.isQuarantined(peer),
                dropped: this.dropped.get(peer) || 0
            }
        }

        return snapshot;
    }

    /**
     * Clear all the frequency counters for publicKeys.
     */
    clearFrequencyRecords() {
        for(const publicKey of this.frequencyRecord.keys()) {
            this.frequencyRecord.set(publicKey, 0);
        }
    }

    /**
     * Clear all message records.
     */
    clearMessageRecords() { this.messageNonceRecord.clear(); }

    /**
     * Clear all frequency counters and message records at once.
     */
    clear() {
        this.clearFrequencyRecords();
        this.clearMessageRecords();
    }
}
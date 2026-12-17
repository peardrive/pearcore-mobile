import { describe, it, expect, beforeEach, vi } from "vitest";
import { MuxManager, FrameTypes } from "../../src/managers/multiplexer.manager";
import { getMockSocket } from "../general.utils";
import { EventEmitter } from "node:stream";
import { SessionManager } from "../../src/managers/session.manager";

describe('MuxManager', () => {
    let muxManager = null;
    let socket = null;
    let info = null;

    beforeEach(() => {
        const emitter = new EventEmitter();
        const sessionManager = new SessionManager();
        muxManager = new MuxManager(emitter, { sessionManager });
        socket = getMockSocket();
        info = {
            publicKey: Buffer.from('mockPublicKey123')
        };
    });

    describe('send', () => {
        it('should send JSON data with correct format', async () => {
            const data = JSON.stringify({ foo: 'bar' });
            await muxManager.send(socket, data, FrameTypes.JSON);

            expect(socket.write).toBeCalled();

            // frame: <type 1-byte> <length 4-bytes> <payload ..>
            const frame = socket.write.mock.calls[0][0];
            expect(frame[0]).toBe(FrameTypes.JSON);

            const payloadLength = frame.readUInt32BE(1);
            expect(payloadLength).toBe(Buffer.byteLength(data, 'utf8'));

            // <type + length 5-bytes> <payload ..>
            const payload = frame.subarray(5).toString('utf8');
            expect(payload).toBe(data);
        });

        it('should send binary stream data with correct frame format', async () => {
            const bufferData = Buffer.from([0x01, 0x02, 0x03]);
            await muxManager.send(socket, bufferData, FrameTypes.STREAM);

            expect(socket.write).toBeCalled();

            const frame = socket.write.mock.calls[0][0];
            expect(frame[0]).toBe(FrameTypes.STREAM);
            expect(frame.readUInt32BE(1)).toBe(3);
            expect(frame.subarray(5)).toEqual(bufferData);
        });
    });

    describe('a write that waits for its connection', () => {
        const FIVE_MB = 5 * 1024 * 1024;
        const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

        it('should close a connection whose queue does not move, and let the next writes fail at once', async () => {
            muxManager.stallMs = 200;
            socket.write = vi.fn(() => false);
            socket.writableLength = FIVE_MB;

            const told = [];
            muxManager.onStall = (s, stall) => { told.push([s, stall]); throw new Error('ignored'); };

            const began = Date.now();
            await muxManager.send(socket, 'one', FrameTypes.JSON);
            const waited = Date.now() - began;

            expect(socket.destroy).toHaveBeenCalled();
            expect(told.length).toBe(1);
            expect(told[0][0]).toBe(socket);
            expect(told[0][1].queuedBytes).toBe(FIVE_MB);
            expect(waited).toBeGreaterThanOrEqual(190);
            expect(waited).toBeLessThan(1500);
            await expect(muxManager.send(socket, 'two', FrameTypes.JSON)).rejects.toThrow('destroyed');
        });

        it('should leave a slow connection alone while its queue gets shorter', async () => {
            muxManager.stallMs = 200;
            socket.write = vi.fn(() => false);
            socket.writableLength = FIVE_MB;

            // slow, not dead: a little leaves every 40 ms, for three times the limit, then it is through
            const trickle = setInterval(() => { socket.writableLength -= 1024; }, 40);
            let done = false;
            const sent = muxManager.send(socket, 'one', FrameTypes.JSON).then(() => { done = true; });

            await sleep(600);
            expect(socket.destroy).not.toHaveBeenCalled();
            expect(done).toBe(false);

            clearInterval(trickle);
            socket.emit('drain');
            await sent;
            expect(socket.destroy).not.toHaveBeenCalled();
        });

        it('should not wait at all under the write budget', async () => {
            muxManager.stallMs = 200;
            socket.write = vi.fn(() => false);
            socket.writableLength = 1024;

            const began = Date.now();
            await muxManager.send(socket, 'one', FrameTypes.JSON);
            expect(Date.now() - began).toBeLessThan(100);
            expect(socket.destroy).not.toHaveBeenCalled();
        });
    });

    describe('route', () => {
        let jsonHandler = null;
        let streamHandler = null;

        beforeEach(() => {
            jsonHandler = vi.fn();
            streamHandler = vi.fn();
            muxManager.setHandlers([
                { type: FrameTypes.JSON, handler: jsonHandler },
                { type: FrameTypes.STREAM, handler: streamHandler }
            ]);
        });

        it('should route a complete JSON frame and call the JSON handler', async () => {
            const payload = JSON.stringify({ foo: 'bar' });
            const frame = muxManager.createFrame(FrameTypes.JSON, payload);
            await muxManager.route(socket, frame, info);

            expect(jsonHandler).toBeCalled();
            expect(jsonHandler).toHaveBeenCalledWith(socket, Buffer.from(payload), info);
            expect(streamHandler).not.toHaveBeenCalled();
        });

        it('should route a complete STREAM frame and call the stream handler', async () => {
            const payload = Buffer.from([0x01, 0x02, 0x03]);
            const frame = muxManager.createFrame(FrameTypes.STREAM, payload);
            await muxManager.route(socket, frame, info);

            expect(streamHandler).toHaveBeenCalled();
            expect(streamHandler).toHaveBeenCalledWith(socket, payload, info);
            expect(jsonHandler).not.toHaveBeenCalled();
        });

        it('should accumulate chunks and call handler only when full frame is received', async () => {
            const payload = JSON.stringify({ chunked: 'message' });
            const frame = muxManager.createFrame(FrameTypes.JSON, payload);

            const chunkOne = frame.subarray(0, 2);
            const chunkTwo = frame.subarray(2);

            await muxManager.route(socket, chunkOne, info);
            expect(jsonHandler).not.toHaveBeenCalled();

            await muxManager.route(socket, chunkTwo, info);
            expect(jsonHandler).toHaveBeenCalled();
            expect(jsonHandler).toHaveBeenCalledWith(socket, Buffer.from(payload, 'utf-8'), info);
        });
    });
});
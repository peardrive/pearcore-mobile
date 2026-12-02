// PearDrive patch (Dec 2 2026): the relay storm of Dec 1 2026. One record of a file that had since changed was
// relayed about 904,000 times in 93 minutes among six devices, because diff() called news what add() refused.
import { describe, expect, it } from 'vitest';
import Database from 'better-sqlite3';
import { SpaceFileListManager } from '../../src/managers/files/files.manager.js';
import { LocalFileRegistry } from '../../src/managers/files/components/registry.js';

const topic = 'topic-1';
const path = 'notes/a.txt';
const makeList = () => new SpaceFileListManager(null, {
    sessionManager: { getCredentials: () => ({ publicKey: 'ME', secretKey: '' }) },
});

describe('SpaceFileListManager: diff() and add() agree', () => {
    it('an older record of a file that changed is not news, so it is not relayed', () => {
        const list = makeList();
        list.add({ topic, path, rootHash: 'h2', publicKey: 'P', timestamp: 200, signature: 's2' });

        let relayed = 0;
        for (let arrival = 0; arrival < 5; arrival++) {
            const older = list.convertStackToList([[path, 'P', 100, 'h1', 's1']]);
            const diff = list.diff({ topic, fileList: older, mode: 'add' });
            list.merge({ topic, fileList: diff });
            relayed += list.convertListToStack(diff).length;
        }

        expect(Object.keys(list.get(topic)[path])).toEqual(['h2']);
        expect(relayed).toBe(0);
    });

    it('a newer record of a changed file is still news, once', () => {
        const list = makeList();
        list.add({ topic, path, rootHash: 'h1', publicKey: 'P', timestamp: 100, signature: 's1' });

        const newer = list.convertStackToList([[path, 'P', 200, 'h2', 's2']]);
        const first = list.diff({ topic, fileList: newer, mode: 'add' });
        list.merge({ topic, fileList: first });
        const second = list.diff({ topic, fileList: newer, mode: 'add' });

        expect(list.convertListToStack(first)).toHaveLength(1);
        expect(Object.keys(second)).toHaveLength(0);
        expect(list.get(topic)[path].h2.peers.P.timestamp).toBe(200);
    });

    it('diff() says news exactly when add() changes the list', () => {
        const list = makeList();
        let disagree = 0;
        let seed = 7;
        const rnd = (n) => { seed = (seed * 48271) % 2147483647; return seed % n; };
        for (let i = 0; i < 20000; i++) {
            const record = {
                topic, path: ['a', 'b'][rnd(2)], publicKey: ['P', 'Q', 'R'][rnd(3)],
                timestamp: [100, 200, 300, 400, 500, 600][rnd(6)], rootHash: ['h1', 'h2', 'h3'][rnd(3)], signature: 's',
            };
            const diff = list.diff({ topic, fileList: list.convertStackToList([[record.path, record.publicKey, record.timestamp, record.rootHash, 's']]), mode: 'add' });
            const news = Object.keys(diff).length > 0;
            const before = JSON.stringify(list.get(topic) ?? {});
            list.add(record);
            const stored = JSON.stringify(list.get(topic) ?? {}) !== before;
            if (news !== stored) disagree++;
        }
        expect(disagree).toBe(0);
    });
});

describe('LocalFileRegistry.signedAdd: a kept record is reused only while it is the newest for its place', () => {
    const makeRegistry = () => {
        const reg = Object.create(LocalFileRegistry.prototype);
        reg.sessionManager = { getDatabase: () => ({ sqlite: new Database(':memory:') }) };
        reg.createSignedEvent = async (e) => ({ topic: e.topic, path: e.path, publicKey: e.publicKey, timestamp: e.timestamp, rootHash: e.rootHash, signature: `sig@${e.timestamp}` });
        return reg;
    };
    const base = { topic, path, publicKey: 'P', secretKey: '' };

    it('the same content again reuses the kept record', async () => {
        const reg = makeRegistry();
        const a = await reg.signedAdd({ ...base, rootHash: 'h1', timestamp: 100 });
        const b = await reg.signedAdd({ ...base, rootHash: 'h1', timestamp: 150 });
        expect(b.timestamp).toBe(100);
        expect(b.signature).toBe(a.signature);
    });

    it('a file that went to a second content and back is signed afresh, newer than anything kept', async () => {
        const reg = makeRegistry();
        await reg.signedAdd({ ...base, rootHash: 'h1', timestamp: 100 });
        await reg.signedAdd({ ...base, rootHash: 'h2', timestamp: 200 });
        const back = await reg.signedAdd({ ...base, rootHash: 'h1', timestamp: 300 });
        expect(back.timestamp).toBe(300);
        expect(back.signature).toBe('sig@300');
        // and that fresh record is now the kept one for h1
        const again = await reg.signedAdd({ ...base, rootHash: 'h1', timestamp: 350 });
        expect(again.timestamp).toBe(300);
    });

    it('a caller\'s older time is raised above the newest kept', async () => {
        const reg = makeRegistry();
        await reg.signedAdd({ ...base, rootHash: 'h1', timestamp: 100 });
        await reg.signedAdd({ ...base, rootHash: 'h2', timestamp: 200 });
        const back = await reg.signedAdd({ ...base, rootHash: 'h1', timestamp: 120 });
        expect(back.timestamp).toBe(201);
    });

    it('a removal forgets the place, so the next record of it is signed with the time given', async () => {
        const reg = makeRegistry();
        await reg.signedAdd({ ...base, rootHash: 'h1', timestamp: 100 });
        await reg.signedAdd({ ...base, rootHash: 'h2', timestamp: 200 });
        reg.forgetSigned(topic, path);
        const fresh = await reg.signedAdd({ ...base, rootHash: 'h1', timestamp: 50 });
        expect(fresh.timestamp).toBe(50);
    });
});

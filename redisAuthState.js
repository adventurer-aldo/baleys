// A drop-in replacement for Baileys' useMultiFileAuthState that stores the
// linked-device session in Redis instead of local files. Local files get
// wiped on every Render deploy (ephemeral filesystem); Redis — specifically
// a free Upstash Redis instance, which persists to disk on its free tier —
// does not. Mirrors Baileys' own file-based implementation, just swapping
// fs.readFile/writeFile for redis.get/set.
import { initAuthCreds, BufferJSON, proto } from '@whiskeysockets/baileys';

export async function useRedisAuthState(redis, keyPrefix = 'baileys:') {
    const writeData = (data, key) =>
        redis.set(keyPrefix + key, JSON.stringify(data, BufferJSON.replacer));

    const readData = async (key) => {
        const raw = await redis.get(keyPrefix + key);
        if (!raw) return null;
        try {
            return JSON.parse(raw, BufferJSON.reviver);
        } catch (e) {
            console.error(`Failed to parse auth data for ${key}:`, e);
            return null;
        }
    };

    const removeData = (key) => redis.del(keyPrefix + key);

    const creds = (await readData('creds')) || initAuthCreds();

    return {
        state: {
            creds,
            keys: {
                get: async (type, ids) => {
                    const data = {};
                    await Promise.all(
                        ids.map(async (id) => {
                            let value = await readData(`${type}-${id}`);
                            if (type === 'app-state-sync-key' && value) {
                                value = proto.Message.AppStateSyncKeyData.fromObject(value);
                            }
                            data[id] = value;
                        })
                    );
                    return data;
                },
                set: async (data) => {
                    const tasks = [];
                    for (const category in data) {
                        for (const id in data[category]) {
                            const value = data[category][id];
                            const key = `${category}-${id}`;
                            tasks.push(value ? writeData(value, key) : removeData(key));
                        }
                    }
                    await Promise.all(tasks);
                },
            },
        },
        saveCreds: () => writeData(creds, 'creds'),
    };
}

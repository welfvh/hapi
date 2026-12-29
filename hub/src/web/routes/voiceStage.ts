import { createHash } from 'node:crypto'
import { z } from 'zod'

// Ephemeral PCM only. A lost stage falls back to the device's complete WAV.
const limit = 50 * 1024 * 1024
const stages = new Map<string, { parts: Buffer[], size: number, timer: ReturnType<typeof setTimeout> }>()
let total = 0

export const stageRequest = z.union([
    z.object({ offset: z.number().int().nonnegative(), pcm: z.string().min(4).max(512 * 1024) }),
    z.object({ header: z.string().length(60), digest: z.string().regex(/^[a-f0-9]{64}$/),
        filename: z.string().regex(/^voice-[a-zA-Z0-9_-]{1,120}\.wav$/) }),
    z.object({ abort: z.literal(true) })
])

function drop(key: string) {
    const stage = stages.get(key)
    if (!stage) return
    clearTimeout(stage.timer)
    total -= stage.size
    stages.delete(key)
}

export function stageVoice(key: string, input: z.infer<typeof stageRequest>): Buffer | number | null {
    if ('abort' in input) {
        drop(key)
        return 0
    }
    let stage = stages.get(key)
    if ('pcm' in input) {
        const part = Buffer.from(input.pcm, 'base64')
        if (input.offset !== (stage?.size ?? 0) || part.length < 2 || (stage?.parts.length ?? 0) >= 1024 || part.length % 2 ||
            input.offset + part.length + 44 > limit || total + part.length > 2 * limit) return null
        if (!stage) {
            if (stages.size >= 64) return null
            stage = { parts: [], size: 0, timer: setTimeout(() => drop(key), 120_000).unref() }
            stages.set(key, stage)
        }
        stage.timer.refresh()
        stage.parts.push(part)
        stage.size += part.length
        total += part.length
        return stage.size
    }
    if (!stage) return null
    drop(key)
    const header = Buffer.from(input.header, 'base64')
    if (header.length !== 44 || header.toString('ascii', 0, 4) !== 'RIFF' ||
        header.toString('ascii', 8, 12) !== 'WAVE' || header.readUInt32LE(40) !== stage.size) return null
    const wav = Buffer.concat([header, ...stage.parts])
    return createHash('sha256').update(wav).digest('hex') === input.digest ? wav : null
}

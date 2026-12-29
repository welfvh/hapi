import { expect, test } from 'bun:test'
import { createHash } from 'node:crypto'
import { stageVoice } from './voiceStage'

test('only finalizes the exact complete WAV once in its original session', () => {
    const header = Buffer.alloc(44)
    header.write('RIFF')
    header.write('WAVE', 8)
    header.writeUInt32LE(6, 40)
    const pcm = Buffer.from([1, 2, 3, 4, 5, 6])
    const wav = Buffer.concat([header, pcm])
    const finish = { header: header.toString('base64'), digest: createHash('sha256').update(wav).digest('hex'), filename: 'voice-test.wav' }
    const first = { offset: 0, pcm: pcm.subarray(0, 4).toString('base64') }
    expect(stageVoice('a', first)).toBe(4)
    expect(stageVoice('a', first)).toBeNull()
    expect(stageVoice('b', finish)).toBeNull()
    expect(stageVoice('a', { offset: 4, pcm: pcm.subarray(4).toString('base64') })).toBe(6)
    expect(stageVoice('a', finish)).toEqual(wav)
    expect(stageVoice('a', finish)).toBeNull()
    expect(stageVoice('a', first)).toBe(4)
    expect(stageVoice('a', finish)).toBeNull()
    expect(stageVoice('a', { offset: 0, pcm: pcm.toString('base64') })).toBe(6)
    expect(stageVoice('a', { ...finish, digest: '0'.repeat(64) })).toBeNull()
    expect(stageVoice('a', first)).toBe(4)
    expect(stageVoice('a', { abort: true })).toBe(0)
    expect(stageVoice('a', finish)).toBeNull()
})

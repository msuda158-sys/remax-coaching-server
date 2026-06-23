// ═══════════════════════════════════════════════════════════════
// RE/MAX Premier — Real-Time AI Call Coaching Server
// Smith Partners & Associates Team
//
// Flow:
// 1. Twilio calls Matthew's phone, connects to contact
// 2. Twilio forks audio to this server via Media Streams WebSocket
// 3. Server buffers audio chunks, transcribes with OpenAI Whisper
// 4. Transcript sent to Claude API for coaching suggestion
// 5. Suggestion pushed to CRM app via Firebase REST API
// ═══════════════════════════════════════════════════════════════

const express    = require('express');
const http       = require('http');
const WebSocket  = require('ws');
const { OpenAI } = require('openai');
const fetch      = require('node-fetch');
const multer     = require('multer');

const app    = express();
const server = http.createServer(app);
const wss    = new WebSocket.Server({ server });

app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(express.raw({ type: 'audio/*', limit: '10mb' }));

const openai = new OpenAI({ apiKey: process.env.OPENAI_API_KEY });

// Firebase REST endpoint
const FIREBASE_URL = process.env.FIREBASE_URL ||
  'https://remax-premier-crm-default-rtdb.firebaseio.com';

// ── Health check ──
app.get('/', (req, res) => {
  res.json({
    status: 'ok',
    service: 'RE/MAX Premier AI Coaching Server',
    team: 'Smith Partners & Associates'
  });
});

// ── TwiML endpoint — tells Twilio to stream audio here ──
app.post('/twiml', (req, res) => {
  const callSid = req.body.CallSid || '';
  const wsUrl   = process.env.RAILWAY_PUBLIC_DOMAIN
    ? `wss://${process.env.RAILWAY_PUBLIC_DOMAIN}/stream`
    : `wss://${req.headers.host}/stream`;

  res.set('Content-Type', 'text/xml');
  res.send(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${wsUrl}">
      <Parameter name="callSid" value="${callSid}"/>
    </Stream>
  </Connect>
</Response>`);
});

// ── Per-call state ──
const callSessions = {};

// ── WebSocket — receives Twilio Media Stream ──
wss.on('connection', (ws) => {
  let sessionId  = null;
  let audioChunks = [];
  let transcriptLog = [];
  let processingTimer = null;
  let chunkCount = 0;

  console.log('[WS] New connection');

  ws.on('message', async (data) => {
    try {
      const msg = JSON.parse(data);

      switch (msg.event) {

        case 'start':
          sessionId = msg.start.callSid || msg.start.streamSid;
          callSessions[sessionId] = { ws, transcriptLog: [], contactName: '' };
          console.log(`[START] Call session: ${sessionId}`);
          break;

        case 'media':
          // Twilio sends audio as base64 mulaw 8kHz
          const chunk = Buffer.from(msg.media.payload, 'base64');
          audioChunks.push(chunk);
          chunkCount++;

          // Process every ~3 seconds of audio (Twilio sends 20ms chunks = 150 chunks)
          if (chunkCount >= 150) {
            chunkCount = 0;
            const audioBuffer = Buffer.concat(audioChunks);
            audioChunks = [];

            // Don't await — process in background
            processAudioChunk(audioBuffer, sessionId, transcriptLog)
              .catch(err => console.error('[AUDIO ERROR]', err.message));
          }
          break;

        case 'stop':
          console.log(`[STOP] Call ended: ${sessionId}`);
          if (sessionId && callSessions[sessionId]) {
            delete callSessions[sessionId];
          }
          // Clear coaching suggestion from Firebase
          await pushToFirebase('coaching/suggestion', null);
          await pushToFirebase('coaching/transcript', null);
          break;
      }
    } catch (err) {
      // Ignore parse errors on binary frames
    }
  });

  ws.on('close', () => {
    console.log('[WS] Connection closed');
  });
});

// ── Process an audio chunk through Whisper → Claude ──
async function processAudioChunk(audioBuffer, sessionId, transcriptLog) {
  if (audioBuffer.length < 1000) return; // Skip tiny chunks (silence)

  try {
    // Convert mulaw 8kHz to WAV for Whisper
    const wavBuffer = mulawToWav(audioBuffer);

    // Transcribe with Whisper
    const { Readable } = require('stream');
    const stream = Readable.from(wavBuffer);
    stream.path = 'audio.wav';

    const transcription = await openai.audio.transcriptions.create({
      file: stream,
      model: 'whisper-1',
      language: 'en',
      prompt: 'Real estate sales call. Agent name Matthew Suda, RE/MAX Premier.'
    });

    const text = (transcription.text || '').trim();
    if (!text || text.length < 4) return;

    console.log(`[TRANSCRIPT] ${text}`);

    // Add to rolling log (keep last 6 exchanges)
    transcriptLog.push(text);
    if (transcriptLog.length > 6) transcriptLog.shift();

    // Push transcript to Firebase so CRM app can show it
    await pushToFirebase('coaching/transcript', {
      text,
      ts: Date.now()
    });

    // Get coaching suggestion from Claude
    const suggestion = await getClaudeSuggestion(transcriptLog, sessionId);
    if (suggestion) {
      await pushToFirebase('coaching/suggestion', {
        text: suggestion,
        ts: Date.now()
      });
    }

  } catch (err) {
    console.error('[PROCESS ERROR]', err.message);
  }
}

// ── Get coaching suggestion from Claude ──
async function getClaudeSuggestion(transcriptLog, sessionId) {
  const session     = callSessions[sessionId] || {};
  const contactName = session.contactName || 'the homeowner';
  const recent      = transcriptLog.slice(-4).join('\n');

  const prompt = `You are a real estate sales coach helping Matthew Suda, a broker associate at RE/MAX Premier in the western Chicago suburbs (Smith Partners & Associates Team).

Matthew is on a live call with ${contactName}, a homeowner with an expired or cancelled listing.

Here is the recent conversation transcript:
"${recent}"

Give Matthew ONE specific, tactical coaching suggestion — what to say RIGHT NOW to move this conversation forward. 

Rules:
- Write the exact words Matthew should say, in quotes
- Maximum 2 sentences
- Focus on: uncovering motivation, handling objections, building rapport, or booking an appointment
- Match the energy of the conversation — if they're hesitant, be soft; if they're interested, move to close
- Do NOT explain your reasoning, just give the line`;

  const response = await fetch('https://api.anthropic.com/v1/messages', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'x-api-key': process.env.ANTHROPIC_API_KEY,
      'anthropic-version': '2023-06-01'
    },
    body: JSON.stringify({
      model: 'claude-sonnet-4-6',
      max_tokens: 150,
      messages: [{ role: 'user', content: prompt }]
    })
  });

  const data = await response.json();
  return data.content?.[0]?.text?.trim() || null;
}

// ── Push data to Firebase REST API ──
async function pushToFirebase(path, data) {
  try {
    const url = `${FIREBASE_URL}/${path}.json`;
    await fetch(url, {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(data)
    });
  } catch (err) {
    console.error('[FIREBASE ERROR]', err.message);
  }
}

// ── Convert mulaw 8kHz buffer to WAV ──
function mulawToWav(mulawBuffer) {
  const sampleRate  = 8000;
  const numChannels = 1;
  const bitsPerSample = 16;

  // Decode mulaw to PCM16
  const pcm = Buffer.alloc(mulawBuffer.length * 2);
  for (let i = 0; i < mulawBuffer.length; i++) {
    pcm.writeInt16LE(mulawDecode(mulawBuffer[i]), i * 2);
  }

  // Build WAV header
  const dataSize   = pcm.length;
  const headerSize = 44;
  const wav        = Buffer.alloc(headerSize + dataSize);

  wav.write('RIFF', 0);
  wav.writeUInt32LE(36 + dataSize, 4);
  wav.write('WAVE', 8);
  wav.write('fmt ', 12);
  wav.writeUInt32LE(16, 16);
  wav.writeUInt16LE(1, 20);
  wav.writeUInt16LE(numChannels, 22);
  wav.writeUInt32LE(sampleRate, 24);
  wav.writeUInt32LE(sampleRate * numChannels * bitsPerSample / 8, 28);
  wav.writeUInt16LE(numChannels * bitsPerSample / 8, 32);
  wav.writeUInt16LE(bitsPerSample, 34);
  wav.write('data', 36);
  wav.writeUInt32LE(dataSize, 40);
  pcm.copy(wav, 44);

  return wav;
}

// ── mulaw decode table ──
function mulawDecode(u) {
  u = ~u & 0xff;
  const sign = u & 0x80 ? -1 : 1;
  const exp  = (u >> 4) & 0x07;
  const mant = u & 0x0f;
  const val  = ((mant << 1) + 33) << (exp + 2);
  return Math.max(-32768, Math.min(32767, sign * (val - 33)));
}

// ── Update contact name for session (called from app) ──
app.post('/session/contact', (req, res) => {
  const { sessionId, contactName } = req.body;
  if (sessionId && callSessions[sessionId]) {
    callSessions[sessionId].contactName = contactName;
  }
  res.json({ ok: true });
});

// ── Start server ──
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`✅ RE/MAX Premier Coaching Server running on port ${PORT}`);
  console.log(`   Smith Partners & Associates Team`);
});

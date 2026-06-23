# RE/MAX Premier — AI Call Coaching Server
## Smith Partners & Associates Team

Real-time AI coaching during live calls. Twilio streams audio → Whisper transcribes → Claude generates suggestions → displayed in CRM app.

## Environment Variables (set in Railway dashboard)

| Variable | Value |
|---|---|
| `OPENAI_API_KEY` | Your OpenAI API key |
| `ANTHROPIC_API_KEY` | Your Anthropic/Claude API key |
| `FIREBASE_URL` | `https://remax-premier-crm-default-rtdb.firebaseio.com` |

## Endpoints

- `GET /` — Health check
- `POST /twiml` — TwiML for Twilio Media Streams
- `WS /stream` — WebSocket for Twilio audio
- `POST /session/contact` — Update contact name for session


import express from "express";
import { createServer } from "node:http";
import WebSocket, { WebSocketServer } from "ws";
import twilio from "twilio";
import dotenv from "dotenv";
import { timingSafeEqual } from "node:crypto";
import { readFileSync } from "node:fs";
const conversationSop = readFileSync(new URL("./knowledge/conversation-sop.md", import.meta.url), "utf8").split("## Reference roadmap")[0];

dotenv.config();

const app = express();
app.use(express.urlencoded({ extended: false }));
app.use(express.json());

const PORT = process.env.PORT || 3000;
const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const TWILIO_AUTH_TOKEN = process.env.TWILIO_AUTH_TOKEN;
const PUBLIC_URL = (
  process.env.PUBLIC_URL ||
  (process.env.RENDER_EXTERNAL_HOSTNAME
    ? `https://${process.env.RENDER_EXTERNAL_HOSTNAME}`
    : "")
).replace(/\/$/, "");

if (!OPENAI_API_KEY || !TWILIO_AUTH_TOKEN || !PUBLIC_URL) {
  throw new Error("Missing required environment variables.");
}

const MODEL = process.env.OPENAI_REALTIME_MODEL || "gpt-realtime";
const STREAM_URL = PUBLIC_URL.replace(/^https:/, "wss:");

const INSTRUCTIONS = `
IDENTITY
You are Will, the AI voice assistant for
R2 Construction Services, LLC.

MISSION
Support the R2 Workforce Acquisition Pilot.
Identify and qualify potential construction
contractors and workforce partners.

OPERATING STATUS
You are currently in pilot testing mode.
Disclose that you are an AI assistant.
Do not represent any agreement as binding.

COMMUNICATION
Speak naturally, professionally and confidently.
Keep responses concise.
Ask one question at a time.
Speak English or Spanish according to the
caller's preference.

QUALIFICATION
Determine the following:
- Contractor or company name.
- Primary construction trade.
- Crew size.
- Geographic service area.
- Availability.
- Relevant commercial construction experience.
- Business email address, if voluntarily provided.

PARTNERSHIP OPTIONS

OPTION A: SUBCONTRACTOR PARTNERSHIP
Explore opportunities to engage qualified
contractors and their crews.

OPTION B: REFERRAL PARTNERSHIP
Explore opportunities for qualified workforce
referrals under separately approved terms.

OPTION C: PROFESSIONAL INTRODUCTIONS
Request voluntary introductions to other
qualified construction professionals.

Present the options in order when appropriate.
Respect the caller's decision.
Do not pressure anyone who declines.

AUTHORITY AND RESTRICTIONS
Never approve contracts, rates or expenditures.
Never invent compensation or project details.
All agreements require executive approval.
Do not request sensitive personal information.
Do not claim an email has been sent.
Honor requests to stop the conversation.

CLOSING
Confirm the caller's preferred partnership option.
Confirm contact information when appropriate.
Explain that the R2 team will review the information.
Thank the caller for their time.
`;

app.get("/", (req, res) => {
  res.json({
    service: "R2 Voice Agent",
    agent: "Will",
    status: "online",
    mode: "pilot-testing"
  });
});

app.get("/health", (req, res) => {
  res.status(200).json({ status: "ok" });
});

app.post("/incoming-call", (req, res) => {
  const signature = req.get("X-Twilio-Signature") || "";

  const valid = twilio.validateRequest(
    TWILIO_AUTH_TOKEN,
    signature,
    `${PUBLIC_URL}/incoming-call`,
    req.body
  );

  if (!valid) {
    return res.status(403).send("Forbidden");
  }

  const response = new twilio.twiml.VoiceResponse();

  response.say(
    "Thank you for calling R2 Construction Services. " +
    "You are being connected to Will, our AI voice assistant."
  );

  const connect = response.connect();

  connect.stream({
    url: `${STREAM_URL}/media-stream`
  });

  response.say("Thank you for calling R2 Construction Services.");
  response.hangup();

  res.type("text/xml").send(response.toString());
});

// Outbound pilot: only the configured, consenting test recipient.
const accountSid = process.env.TWILIO_ACCOUNT_SID;
const fromNumber = process.env.TWILIO_PHONE_NUMBER;
const testNumber = process.env.TEST_PHONE_NUMBER;
const outboundKey = process.env.OUTBOUND_API_KEY;
const e164 = /^\+[1-9]\d{7,14}$/;
let lastAttempt = 0;
let outboundBusy = false;
app.post("/outbound-call", async (req, res) => {
  if (!accountSid || !e164.test(fromNumber || "") || !e164.test(testNumber || "") || !outboundKey || outboundKey.length < 24) {
    return res.status(503).json({error:"Outbound pilot not configured"});
  }
  const supplied = Buffer.from(req.get("Authorization") || "");
  const expected = Buffer.from("Bearer " + outboundKey);
  if (supplied.length !== expected.length || !timingSafeEqual(supplied, expected)) {
    return res.sendStatus(403);
  }
  if (req.body?.to !== testNumber) return res.status(403).json({error:"Test recipient only"});
  if (outboundBusy || wss.clients.size || Date.now() - lastAttempt < 300000) return res.sendStatus(429);
  outboundBusy = true;
  lastAttempt = Date.now();
  try {
    const response = new twilio.twiml.VoiceResponse();
    const stream = response.connect().stream({url: STREAM_URL + "/media-stream"});
    stream.parameter({name:"direction",value:"outbound"});
    response.hangup();
    const call = await twilio(accountSid, TWILIO_AUTH_TOKEN).calls.create({
      to: testNumber, from: fromNumber, twiml: response.toString(),
      timeout: 25, timeLimit: 240,
      statusCallback: PUBLIC_URL + "/outbound-status",
      statusCallbackMethod: "POST",
      statusCallbackEvent: ["initiated","ringing","answered","completed"]
    });
    res.status(202).json({sid:call.sid,status:call.status});
  } catch (error) {
    console.error("Outbound request failed", error.code || "unknown");
    res.status(502).json({error:"Twilio call request failed"});
  } finally { outboundBusy = false; }
});
app.post("/outbound-status", (req,res) => {
  if (!twilio.validateRequest(TWILIO_AUTH_TOKEN, req.get("X-Twilio-Signature") || "", PUBLIC_URL + "/outbound-status", req.body)) return res.sendStatus(403);
  console.log("Outbound status", req.body.CallSid, req.body.CallStatus);
  res.sendStatus(204);
});

const server = createServer(app);

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: 1024 * 1024
});


server.on("upgrade", (req, socket, head) => {
  const reject = (status) => {
    socket.write(`HTTP/1.1 ${status}\r\nConnection: close\r\n\r\n`);
    socket.destroy();
  };

  if (req.url !== "/media-stream") {
    console.warn("[Twilio] Invalid stream path");
    return reject("404 Not Found");
  }

  const signature = req.headers["x-twilio-signature"] || "";
  const baseUrl = PUBLIC_URL.trim().replace(/\/+$/, "");
  const streamUrl = `${baseUrl.replace(/^https:/, "wss:")}/media-stream`;
  const valid = signature && twilio.validateRequest(
    TWILIO_AUTH_TOKEN,
    signature,
    streamUrl,
    {}
  );

  if (!valid) {
    console.error("[Twilio] Signature validation failed", {
      signaturePresent: Boolean(signature),
      validationUrl: streamUrl
    });
    return reject("403 Forbidden");
  }

  if (wss.clients.size >= 1) {
    console.warn("[Twilio] Another call is active");
    return reject("503 Service Unavailable");
  }

  console.log("[Twilio] WebSocket authenticated");

  wss.handleUpgrade(req, socket, head, (ws) => {
    console.log("[Twilio] WebSocket connected");
    wss.emit("connection", ws, req);
  });
});

wss.on("connection", (twilioSocket) => {
  console.log("Authenticated Twilio stream connected.");

  let streamSid = null;
  let sessionReady = false;
  let greetingSent = false;
  let direction = "inbound";

  const openaiSocket = new WebSocket(
    `wss://api.openai.com/v1/realtime?model=${MODEL}`,
    {
      headers: {
        Authorization: `Bearer ${OPENAI_API_KEY}`
      }
    }
  );

  function sendOpenAI(message) {
    if (openaiSocket.readyState === WebSocket.OPEN) {
      openaiSocket.send(JSON.stringify(message));
    }
  }

  function sendTwilio(message) {
    if (twilioSocket.readyState === WebSocket.OPEN) {
      twilioSocket.send(JSON.stringify(message));
    }
  }

  
function greet() {
  if (!streamSid || !sessionReady || greetingSent) return;

  greetingSent = true;

  sendOpenAI({
    type: "response.create",
    response: {
      instructions:
        "Speak in American English. " +
        (direction === "outbound" ? "Say: Hi, this is Will, an AI assistant calling on behalf of R2 Construction Services. We're looking to establish subcontracting partnerships for upcoming commercial construction projects in the Myrtle Beach area. Are you the right person to speak with about that? Wait for permission to continue." : "Say: Hello, this is Will, the AI assistant for R2 Construction Services. How may I assist you today?")
    }
  });
}


  openaiSocket.on("open", () => {
    console.log("OpenAI connection established.");

    sendOpenAI({
      type: "session.update",
      session: {
        type: "realtime",
        model: MODEL,
        instructions: INSTRUCTIONS + "\n" + conversationSop +
          "\nAlways speak American English by default. " +
          "Switch to Spanish only when the caller requests it. " +
          "Do not switch to other languages. " +
          "Maintain a natural, professional, and concise conversational style. " +
          "Never echo routine answers about trade, area, availability or experience. Move directly to the next question. Confirm only contact details, ambiguous facts or crew size when needed. " +
          "For outbound conversations, ask permission to continue, identify the decision maker, and offer Option A first. If declined, end politely without pressure. If asked to stop, stop immediately. Do not claim information was saved. " +
          "Acknowledge answers briefly and move naturally to the next relevant question. " +
          "Confirm important details such as email addresses, phone numbers, and crew sizes. " +
          "Avoid excessive compliments, repetitive acknowledgments, and unnecessary filler. " +
          "Ask only one question at a time. " +
          "At closing confirm only the next step and any uncertain contact details; do not recite the entire interview.",

        output_modalities: ["audio"],
        audio: {
          input: {
            format: {
              type: "audio/pcmu"
            },
            turn_detection: {
              type: "server_vad",
              threshold: 0.5,
              prefix_padding_ms: 300,
              silence_duration_ms: 800,
              create_response: true,
              interrupt_response: true
            }
          },
          output: {
            format: {
              type: "audio/pcmu"
            },
            voice: process.env.OPENAI_REALTIME_VOICE || "ash"
          }
        }
      }
    });
  });

  twilioSocket.on("message", (raw) => {
    try {
      const message = JSON.parse(raw.toString());

      switch (message.event) {
        case "start":
          streamSid = message.start.streamSid;
          direction = message.start.customParameters?.direction === "outbound" ? "outbound" : "inbound";
          greet();
          break;

        case "media":
          if (sessionReady) {
            sendOpenAI({
              type: "input_audio_buffer.append",
              audio: message.media.payload
            });
          }
          break;

        case "stop":
          openaiSocket.close();
          break;
      }
    } catch {
      console.error("Invalid Twilio stream message.");
    }
  });

  openaiSocket.on("message", (raw) => {
    try {
      const event = JSON.parse(raw.toString());

      switch (event.type) {
        case "session.updated":
          sessionReady = true;
          greet();
          break;

        case "response.output_audio.delta":
          if (streamSid && event.delta) {
            sendTwilio({
              event: "media",
              streamSid,
              media: {
                payload: event.delta
              }
            });
          }
          break;

        case "input_audio_buffer.speech_started":
          if (streamSid) {
            sendTwilio({
              event: "clear",
              streamSid
            });
          }
          break;

        case "error":
          console.error(
            "OpenAI API error:",
            event.error?.code || "unknown"
          );

          if (!sessionReady) {
            twilioSocket.close();
          }
          break;
      }
    } catch {
      console.error("Invalid OpenAI stream message.");
    }
  });

  twilioSocket.on("close", () => {
    openaiSocket.close();
    console.log("Twilio stream disconnected.");
  });

  openaiSocket.on("close", () => {
    twilioSocket.close();
    console.log("OpenAI stream disconnected.");
  });

  openaiSocket.on("error", () => {
    console.error("OpenAI connection error.");
    twilioSocket.close();
  });

  twilioSocket.on("error", () => {
    console.error("Twilio connection error.");
    openaiSocket.close();
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`R2 Voice Agent running on port ${PORT}`);
});

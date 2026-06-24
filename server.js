const { Server } = require('socket.io');
const http = require('http');
const fs = require('fs');
const path = require('path');
const { Expo } = require('expo-server-sdk');

const PORT = process.env.SIGNALING_PORT || 3001;
const expo = new Expo();
const TOKENS_FILE = path.join(process.cwd(), 'data', 'push-tokens.json');
const CALL_TIMEOUT_MS = 55000;
const activeCalls = new Map();

// nosemgrep: problem-based-packs.insecure-transport.js-node.using-http-server.using-http-server
const server = http.createServer();

const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

const getPushToken = (userId) => {
  try {
    if (!fs.existsSync(TOKENS_FILE)) return null;
    const tokens = JSON.parse(fs.readFileSync(TOKENS_FILE, 'utf8'));
    return tokens[userId] || null;
  } catch (error) {
    console.error('[Signaling] Failed to read push token:', error);
    return null;
  }
};

const sendIncomingCallPush = async (data) => {
  try {
    const token = getPushToken(data.targetId);
    if (!token || !Expo.isExpoPushToken(token)) return;

    const callType = data.isVideo ? 'video' : 'voice';
    const messages = [{
      to: token,
      sound: 'default',
      title: `${data.callerName || 'AmoMarket user'} is calling`,
      body: `Incoming ${callType} call`,
      channelId: 'incoming-calls',
      priority: 'high',
      data: {
        type: 'INCOMING_CALL',
        callerId: data.callerId,
        callerName: data.callerName || 'AmoMarket user',
        targetId: data.targetId,
        isVideo: data.isVideo === true,
        conversationId: data.conversationId || null,
        callId: data.callId || null,
      },
    }];

    const chunks = expo.chunkPushNotifications(messages);
    for (const chunk of chunks) {
      await expo.sendPushNotificationsAsync(chunk);
    }
  } catch (error) {
    console.error('[Signaling] Incoming call push failed:', error);
  }
};

const clearTrackedCall = (callId) => {
  const tracked = activeCalls.get(callId);
  if (tracked?.timer) clearTimeout(tracked.timer);
  activeCalls.delete(callId);
};

io.on('connection', (socket) => {
  console.log(`[Signaling] Socket connected: ${socket.id}`);

  // Register user to a room named by their userId
  socket.on('register', (userId, cb) => {
    if (!userId) {
      if (typeof cb === 'function') cb({ ok: false });
      return;
    }
    socket.join(userId);
    console.log(`[Signaling] User ${userId} registered on socket ${socket.id}`);
    // Ack back to client to confirm registration
    try {
      if (typeof cb === 'function') cb({ ok: true, userId });
      socket.emit('registered', { userId });
    } catch (err) {
      console.warn('[Signaling] Failed to ack registration:', err);
    }
  });

  // Initiate a call
  socket.on('call_user', async (data) => {
    // data: { callerId, callerName, targetId, isVideo, callId, conversationId }
    console.log(`[Signaling] Call initiated by ${data.callerId} to ${data.targetId}`);
    if (data.callId) {
      clearTrackedCall(data.callId);
      const timer = setTimeout(async () => {
        const tracked = activeCalls.get(data.callId);
        if (!tracked) return;
        activeCalls.delete(data.callId);
        console.log(`[Signaling] Call timed out for ${data.targetId} from ${data.callerId}`);
        io.to(data.callerId).emit('call_missed', data);
      }, CALL_TIMEOUT_MS);
      activeCalls.set(data.callId, { ...data, timer });
    }
    io.to(data.targetId).emit('incoming_call', data);
    await sendIncomingCallPush(data);
  });

  socket.on('ringing_call', (data) => {
    // data: { callerId, targetId, callId, conversationId }
    console.log(`[Signaling] Call ringing for ${data.targetId}, notifying ${data.callerId}`);
    io.to(data.callerId).emit('call_ringing', data);
  });

  // Target user accepts the call
  socket.on('accept_call', (data) => {
    // data: { callerId, targetId }
    console.log(`[Signaling] Call accepted by ${data.targetId} from ${data.callerId}`);
    if (data.callId) clearTrackedCall(data.callId);
    io.to(data.callerId).emit('call_accepted', data);
  });

  // Target user rejects the call
  socket.on('reject_call', (data) => {
    // data: { callerId, targetId }
    console.log(`[Signaling] Call rejected by ${data.targetId} from ${data.callerId}`);
    if (data.callId) clearTrackedCall(data.callId);
    io.to(data.callerId).emit('call_rejected', data);
  });

  socket.on('miss_call', (data) => {
    // data: { callerId, targetId, callId, conversationId }
    console.log(`[Signaling] Call missed by ${data.targetId} from ${data.callerId}`);
    if (data.callId) clearTrackedCall(data.callId);
    io.to(data.callerId).emit('call_missed', data);
  });

  // Either user ends the call
  socket.on('end_call', (data) => {
    // data: { toUserId }
    console.log(`[Signaling] Call ended, notifying ${data.toUserId}`);
    if (data.callId) clearTrackedCall(data.callId);
    io.to(data.toUserId).emit('call_ended', data);
  });

  // WebRTC Signaling: Offer
  socket.on('webrtc_offer', (data) => {
    // data: { targetId, sdp }
    io.to(data.targetId).emit('webrtc_offer', data);
  });

  // WebRTC Signaling: Answer
  socket.on('webrtc_answer', (data) => {
    // data: { targetId, sdp }
    io.to(data.targetId).emit('webrtc_answer', data);
  });

  // WebRTC Signaling: ICE Candidate
  socket.on('ice_candidate', (data) => {
    // data: { targetId, candidate }
    io.to(data.targetId).emit('ice_candidate', data);
  });

  // WebRTC Signaling: Audio → Video upgrade request
  socket.on('upgrade_to_video', (data) => {
    // data: { callerId, targetId }
    console.log(`[Signaling] Video upgrade requested by ${data.callerId} to ${data.targetId}`);
    io.to(data.targetId).emit('upgrade_to_video', data);
  });

  socket.on('disconnect', () => {
    console.log(`[Signaling] Socket disconnected: ${socket.id}`);
  });
});

server.listen(PORT, () => {
  console.log(`Signaling server listening on port ${PORT}`);
});

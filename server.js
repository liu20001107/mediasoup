const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const mediasoup = require('mediasoup');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static('public'));

let worker;

const rooms = new Map();
const keyFrameIntervals = new Map();

const mediaCodecs = [
  {
    kind: 'audio',
    mimeType: 'audio/opus',
    clockRate: 48000,
    channels: 2
  },
  {
    kind: 'video',
    mimeType: 'video/VP8',
    clockRate: 90000,
    parameters: {}
  },
  {
    kind: 'video',
    mimeType: 'video/H264',
    clockRate: 90000,
    parameters: {
      'packetization-mode': 1,
      'profile-level-id': '42e01f',
      'level-asymmetry-allowed': 1
    }
  }
];

function makeId(prefix = 'id') {
  return `${prefix}-${Math.random().toString(36).slice(2, 10)}-${Date.now().toString(36)}`;
}

async function createWorker() {
  worker = await mediasoup.createWorker({
    rtcMinPort: 40000,
    rtcMaxPort: 49999
  });

  worker.on('died', () => {
    console.error('mediasoup worker died');
    process.exit(1);
  });

  console.log('mediasoup worker created');
}

async function getOrCreateRoom(roomId) {
  let room = rooms.get(roomId);
  if (room) return room;

  const router = await worker.createRouter({ mediaCodecs });
  room = {
    id: roomId,
    router,
    peers: new Map(),
    activeSpeakerPeerId: null
  };

  rooms.set(roomId, room);
  console.log('room created:', roomId);
  return room;
}

function getRoom(roomId) {
  return rooms.get(roomId);
}

async function createWebRtcTransport(router) {
  const transport = await router.createWebRtcTransport({
    listenIps: [
      {
        ip: '127.0.0.1',
        announcedIp: '127.0.0.1'
      }
    ],
    enableUdp: true,
    enableTcp: true,
    preferUdp: true
  });

  console.log('transport created:', transport.id);
  return transport;
}

function safeSend(ws, payload) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function removeFromArray(arr, item) {
  const index = arr.indexOf(item);
  if (index !== -1) arr.splice(index, 1);
}

function broadcastToRoom(room, payload, exceptPeerId = null) {
  for (const [otherPeerId, otherPeer] of room.peers.entries()) {
    if (otherPeerId === exceptPeerId) continue;
    safeSend(otherPeer.ws, payload);
  }
}

function stopKeyFrameRequests(consumerId) {
  const timer = keyFrameIntervals.get(consumerId);
  if (timer) {
    clearInterval(timer);
    keyFrameIntervals.delete(consumerId);
  }
}

async function requestKeyFrameSafe(consumer) {
  if (
    consumer &&
    !consumer.closed &&
    consumer.kind === 'video' &&
    typeof consumer.requestKeyFrame === 'function'
  ) {
    try {
      await consumer.requestKeyFrame();
      console.log('keyframe requested:', consumer.id);
    } catch (err) {
      console.error('requestKeyFrame error:', err);
    }
  }
}

function startKeyFrameRequests(consumer) {
  if (
    !consumer ||
    consumer.closed ||
    consumer.kind !== 'video' ||
    typeof consumer.requestKeyFrame !== 'function'
  ) {
    return;
  }

  stopKeyFrameRequests(consumer.id);

  let attempts = 0;
  const timer = setInterval(async () => {
    if (consumer.closed) {
      stopKeyFrameRequests(consumer.id);
      return;
    }

    attempts += 1;
    await requestKeyFrameSafe(consumer);

    if (attempts >= 10) {
      stopKeyFrameRequests(consumer.id);
    }
  }, 500);

  keyFrameIntervals.set(consumer.id, timer);
}

function getPeerPublicInfo(peer) {
  return {
    peerId: peer.id,
    peerName: peer.name,
    role: peer.role,
    micEnabled: peer.micEnabled,
    camEnabled: peer.camEnabled
  };
}

function notifyPeerList(room) {
  const peers = [];
  for (const [, peer] of room.peers.entries()) {
    peers.push(getPeerPublicInfo(peer));
  }

  broadcastToRoom(room, {
    action: 'peerList',
    data: peers
  });
}

function notifyPeerJoined(room, peer) {
  broadcastToRoom(room, {
    action: 'peerJoined',
    data: getPeerPublicInfo(peer)
  }, peer.id);

  notifyPeerList(room);
}

function notifyPeerLeft(room, peer) {
  broadcastToRoom(room, {
    action: 'peerLeft',
    data: {
      peerId: peer.id,
      peerName: peer.name
    }
  }, peer.id);

  notifyPeerList(room);
}

function notifyPeerStateChanged(room, peer) {
  broadcastToRoom(room, {
    action: 'peerStateChanged',
    data: getPeerPublicInfo(peer)
  }, null);

  notifyPeerList(room);
}

function notifyProducerClosed(room, producerMeta, exceptPeerId = null) {
  broadcastToRoom(
    room,
    {
      action: 'producerClosed',
      data: {
        producerId: producerMeta.id,
        peerId: producerMeta.peerId,
        peerName: producerMeta.peerName,
        kind: producerMeta.kind
      }
    },
    exceptPeerId
  );
}

function setActiveSpeaker(room, peerId) {
  if (room.activeSpeakerPeerId === peerId) return;
  room.activeSpeakerPeerId = peerId || null;

  broadcastToRoom(room, {
    action: 'activeSpeaker',
    data: {
      peerId: room.activeSpeakerPeerId
    }
  });
}

function closeConsumer(peer, consumer) {
  if (!consumer) return;

  stopKeyFrameRequests(consumer.id);

  try {
    consumer.close();
  } catch (err) {
    console.warn('consumer close error:', err);
  }

  removeFromArray(peer.consumers, consumer);
}

function closeProducer(peer, producer) {
  if (!producer) return;

  const room = getRoom(peer.roomId);
  const producerMeta = {
    id: producer.id,
    peerId: peer.id,
    peerName: peer.name,
    kind: producer.kind
  };

  try {
    producer.close();
  } catch (err) {
    console.warn('producer close error:', err);
  }

  removeFromArray(peer.producers, producer);

  if (room) {
    notifyProducerClosed(room, producerMeta, peer.id);
  }

  console.log('producer closed:', producer.id, producer.kind);
}

function closeTransport(peer, transport) {
  if (!transport) return;

  try {
    transport.close();
  } catch (err) {
    console.warn('transport close error:', err);
  }

  removeFromArray(peer.transports, transport);
}

function cleanupRoomIfEmpty(roomId) {
  const room = getRoom(roomId);
  if (!room) return;

  if (room.peers.size === 0) {
    try {
      room.router.close();
    } catch (err) {
      console.warn('router close error:', err);
    }

    rooms.delete(roomId);
    console.log('room removed:', roomId);
  }
}

function closePeer(peer) {
  if (!peer) return;

  const room = getRoom(peer.roomId);

  for (const consumer of [...peer.consumers]) {
    closeConsumer(peer, consumer);
  }

  for (const producer of [...peer.producers]) {
    closeProducer(peer, producer);
  }

  for (const transport of [...peer.transports]) {
    closeTransport(peer, transport);
  }

  if (room) {
    room.peers.delete(peer.id);

    if (room.activeSpeakerPeerId === peer.id) {
      setActiveSpeaker(room, null);
    }

    notifyPeerLeft(room, peer);
    cleanupRoomIfEmpty(peer.roomId);
  }
}

wss.on('connection', (ws) => {
  console.log('client connected');

  const peer = {
    id: makeId('peer'),
    ws,
    roomId: null,
    name: null,
    role: null,
    micEnabled: true,
    camEnabled: true,
    audioLevel: 0,
    transports: [],
    producers: [],
    consumers: []
  };

  ws.on('message', async (message) => {
    try {
      const data = JSON.parse(message.toString());

      switch (data.action) {
        case 'joinRoom': {
          const roomId = String(data.roomId || '').trim();
          const name = String(data.name || '').trim() || peer.id;
          const role = String(data.role || 'participant');

          if (!roomId) {
            safeSend(ws, {
              action: 'error',
              data: { message: 'roomId is required' }
            });
            return;
          }

          const room = await getOrCreateRoom(roomId);

          peer.roomId = roomId;
          peer.name = name;
          peer.role = role;
          peer.micEnabled = true;
          peer.camEnabled = true;
          peer.audioLevel = 0;

          room.peers.set(peer.id, peer);

          console.log('joinRoom:', roomId, peer.id, role, name);

          safeSend(ws, {
            action: 'joinedRoom',
            data: {
              peerId: peer.id,
              roomId,
              name,
              role
            }
          });

          safeSend(ws, {
            action: 'routerRtpCapabilities',
            data: room.router.rtpCapabilities
          });

          safeSend(ws, {
            action: 'peerList',
            data: Array.from(room.peers.values()).map(getPeerPublicInfo)
          });

          safeSend(ws, {
            action: 'activeSpeaker',
            data: { peerId: room.activeSpeakerPeerId }
          });

          notifyPeerJoined(room, peer);
          break;
        }

        case 'createTransport': {
          const room = getRoom(peer.roomId);
          if (!room) return;

          const transport = await createWebRtcTransport(room.router);
          peer.transports.push(transport);

          transport.on('dtlsstatechange', (state) => {
            console.log('transport dtlsstatechange:', transport.id, state);
            if (state === 'closed') {
              closeTransport(peer, transport);
            }
          });

          transport.on('close', () => {
            console.log('transport close event:', transport.id);
            removeFromArray(peer.transports, transport);
          });

          safeSend(ws, {
            action: 'transportCreated',
            data: {
              id: transport.id,
              iceParameters: transport.iceParameters,
              iceCandidates: transport.iceCandidates,
              dtlsParameters: transport.dtlsParameters
            }
          });

          break;
        }

        case 'connectTransport': {
          const transport = peer.transports.find((t) => t.id === data.transportId);
          if (!transport) return;

          await transport.connect({ dtlsParameters: data.dtlsParameters });

          safeSend(ws, {
            action: 'transportConnected',
            data: { transportId: transport.id }
          });

          break;
        }

        case 'produce': {
          const room = getRoom(peer.roomId);
          if (!room) return;

          const transport = peer.transports.find((t) => t.id === data.transportId);
          if (!transport) return;

          const producer = await transport.produce({
            kind: data.kind,
            rtpParameters: data.rtpParameters,
            appData: {
              peerId: peer.id,
              peerName: peer.name,
              roomId: peer.roomId
            }
          });

          peer.producers.push(producer);

          console.log('produced:', producer.id, producer.kind, peer.name);

          producer.on('transportclose', () => {
            removeFromArray(peer.producers, producer);
          });

          producer.on('close', () => {
            removeFromArray(peer.producers, producer);
          });

          safeSend(ws, {
            action: 'produced',
            data: {
              producerId: producer.id,
              peerId: peer.id,
              peerName: peer.name,
              kind: producer.kind
            }
          });

          broadcastToRoom(
            room,
            {
              action: 'newProducer',
              data: {
                producerId: producer.id,
                peerId: peer.id,
                peerName: peer.name,
                kind: producer.kind
              }
            },
            peer.id
          );

          break;
        }

        case 'getProducers': {
          const room = getRoom(peer.roomId);
          if (!room) return;

          const producerList = [];

          for (const [otherPeerId, otherPeer] of room.peers.entries()) {
            if (otherPeerId === peer.id) continue;

            for (const producer of otherPeer.producers) {
              if (!producer.closed) {
                producerList.push({
                  producerId: producer.id,
                  peerId: otherPeer.id,
                  peerName: otherPeer.name,
                  kind: producer.kind
                });
              }
            }
          }

          safeSend(ws, {
            action: 'producerList',
            data: producerList
          });

          break;
        }

        case 'consume': {
          const room = getRoom(peer.roomId);
          if (!room) return;

          const transport = peer.transports.find((t) => t.id === data.transportId);
          if (!transport) return;

          let producerOwner = null;
          let targetProducer = null;

          for (const [, p] of room.peers.entries()) {
            const producer = p.producers.find((prod) => prod.id === data.producerId);
            if (producer) {
              producerOwner = p;
              targetProducer = producer;
              break;
            }
          }

          if (!targetProducer || !producerOwner) {
            safeSend(ws, {
              action: 'consumeError',
              data: {
                producerId: data.producerId,
                message: 'producer not found'
              }
            });
            return;
          }

          if (!room.router.canConsume({
            producerId: data.producerId,
            rtpCapabilities: data.rtpCapabilities
          })) {
            safeSend(ws, {
              action: 'consumeError',
              data: {
                producerId: data.producerId,
                message: 'cannot consume'
              }
            });
            return;
          }

          const consumer = await transport.consume({
            producerId: data.producerId,
            rtpCapabilities: data.rtpCapabilities,
            paused: true,
            appData: {
              producerId: data.producerId,
              producerPeerId: producerOwner.id,
              producerPeerName: producerOwner.name
            }
          });

          peer.consumers.push(consumer);

          consumer.on('transportclose', () => {
            stopKeyFrameRequests(consumer.id);
            removeFromArray(peer.consumers, consumer);
          });

          consumer.on('producerclose', () => {
            stopKeyFrameRequests(consumer.id);
            removeFromArray(peer.consumers, consumer);

            try {
              consumer.close();
            } catch (err) {
              console.warn('consumer close on producerclose error:', err);
            }

            safeSend(ws, {
              action: 'producerClosed',
              data: {
                producerId: data.producerId,
                peerId: producerOwner.id,
                peerName: producerOwner.name,
                kind: consumer.kind
              }
            });
          });

          safeSend(ws, {
            action: 'consuming',
            data: {
              id: consumer.id,
              producerId: data.producerId,
              peerId: producerOwner.id,
              peerName: producerOwner.name,
              kind: consumer.kind,
              rtpParameters: consumer.rtpParameters
            }
          });

          break;
        }

        case 'resumeConsumer': {
          const consumer = peer.consumers.find((c) => c.id === data.consumerId);
          if (!consumer) return;

          await consumer.resume();

          if (consumer.kind === 'video') {
            await requestKeyFrameSafe(consumer);
            startKeyFrameRequests(consumer);
          }

          safeSend(ws, {
            action: 'consumerResumed',
            data: {
              consumerId: consumer.id
            }
          });

          break;
        }

        case 'videoStarted': {
          const consumer = peer.consumers.find((c) => c.id === data.consumerId);
          if (!consumer) return;

          stopKeyFrameRequests(consumer.id);
          break;
        }

        case 'updatePeerState': {
          const room = getRoom(peer.roomId);
          if (!room) return;

          if (typeof data.micEnabled === 'boolean') {
            peer.micEnabled = data.micEnabled;
          }

          if (typeof data.camEnabled === 'boolean') {
            peer.camEnabled = data.camEnabled;
          }

          notifyPeerStateChanged(room, peer);
          break;
        }

        case 'chatMessage': {
          const room = getRoom(peer.roomId);
          if (!room) return;

          const text = String(data.text || '').trim();
          if (!text) return;

          const payload = {
            action: 'chatMessage',
            data: {
              id: makeId('msg'),
              peerId: peer.id,
              peerName: peer.name,
              text,
              timestamp: Date.now()
            }
          };

          broadcastToRoom(room, payload, null);
          break;
        }

        case 'audioLevel': {
          const room = getRoom(peer.roomId);
          if (!room) return;

          const level = Number(data.level || 0);
          peer.audioLevel = Number.isFinite(level) ? level : 0;

          let bestPeer = null;
          for (const [, p] of room.peers.entries()) {
            if (!p.micEnabled) continue;
            if (!bestPeer || p.audioLevel > bestPeer.audioLevel) {
              bestPeer = p;
            }
          }

          const threshold = 0.03;
          if (!bestPeer || bestPeer.audioLevel < threshold) {
            setActiveSpeaker(room, null);
          } else {
            setActiveSpeaker(room, bestPeer.id);
          }

          break;
        }

        default:
          console.log('unknown action:', data.action);
      }
    } catch (err) {
      console.error('message handling error:', err);
    }
  });

  ws.on('close', () => {
    console.log('client disconnected');
    closePeer(peer);
  });
});

(async () => {
  await createWorker();

  server.listen(4000, () => {
    console.log('server running at http://localhost:4000');
  });
})();
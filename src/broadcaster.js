import { Device } from 'mediasoup-client';

const ws = new WebSocket('ws://localhost:4000');
const localVideo = document.getElementById('localVideo');

let device;
let sendTransport;
let localStream;
let transportConnectTimeout = null;

function waitForMessage(action, predicate = () => true, timeout = 10000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      ws.removeEventListener('message', handler);
      reject(new Error(`waitForMessage timeout: ${action}`));
    }, timeout);

    const handler = (event) => {
      try {
        const msg = JSON.parse(event.data);
        console.log('[waitForMessage]', msg.action, msg.data);

        if (msg.action === action && predicate(msg.data, msg)) {
          clearTimeout(timer);
          ws.removeEventListener('message', handler);
          resolve(msg.data);
        }
      } catch (err) {
        console.error('waitForMessage parse error:', err);
      }
    };

    ws.addEventListener('message', handler);
  });
}

async function playLocalVideo() {
  try {
    await localVideo.play();
    console.log('localVideo play ok');
  } catch (err) {
    console.error('localVideo play error:', err);
  }
}

ws.onopen = async () => {
  try {
    console.log('broadcaster ws connected');

    ws.send(JSON.stringify({
      action: 'join',
      role: 'broadcaster'
    }));

    const routerRtpCapabilities = await waitForMessage('routerRtpCapabilities');
    console.log('routerRtpCapabilities:', routerRtpCapabilities);

    device = new Device();
    await device.load({ routerRtpCapabilities });
    console.log('device loaded');

    ws.send(JSON.stringify({ action: 'createTransport' }));
    const transportInfo = await waitForMessage('transportCreated');
    console.log('transportInfo:', transportInfo);

    sendTransport = device.createSendTransport(transportInfo);
    console.log('sendTransport created:', sendTransport.id);

    sendTransport.on('connect', ({ dtlsParameters }, callback, errback) => {
      const handler = (event) => {
        try {
          const msg = JSON.parse(event.data);
          if (
            msg.action === 'transportConnected' &&
            (!msg.data || !msg.data.transportId || msg.data.transportId === sendTransport.id)
          ) {
            ws.removeEventListener('message', handler);
            if (transportConnectTimeout) clearTimeout(transportConnectTimeout);
            callback();
          }
        } catch (err) {
          console.error('sendTransport connect parse error:', err);
        }
      };

      ws.addEventListener('message', handler);

      ws.send(JSON.stringify({
        action: 'connectTransport',
        transportId: sendTransport.id,
        dtlsParameters
      }));

      transportConnectTimeout = setTimeout(() => {
        ws.removeEventListener('message', handler);
        errback(new Error('transportConnected timeout'));
      }, 10000);
    });

    sendTransport.on('produce', ({ kind, rtpParameters }, callback, errback) => {
      waitForMessage(
        'produced',
        (data) => data && data.kind === kind,
        10000
      )
        .then((data) => {
          callback({ id: data.producerId });
        })
        .catch((err) => {
          errback(err);
        });

      ws.send(JSON.stringify({
        action: 'produce',
        transportId: sendTransport.id,
        kind,
        rtpParameters
      }));
    });

    localStream = await navigator.mediaDevices.getUserMedia({
      video: {
        width: { ideal: 1280 },
        height: { ideal: 720 },
        frameRate: { ideal: 30 }
      },
      audio: true
    });

    localVideo.srcObject = localStream;
    localVideo.autoplay = true;
    localVideo.playsInline = true;
    localVideo.muted = true;
    localVideo.controls = true;

    localVideo.onloadedmetadata = async () => {
      await playLocalVideo();
    };

    const videoTrack = localStream.getVideoTracks()[0];
    const audioTrack = localStream.getAudioTracks()[0];

    await sendTransport.produce({
      track: videoTrack,
      encodings: [
        {
          maxBitrate: 1500000
        }
      ],
      codecOptions: {
        videoGoogleStartBitrate: 1000
      }
    });

    await sendTransport.produce({
      track: audioTrack
    });

    console.log('broadcaster started');
  } catch (err) {
    console.error('broadcaster error:', err);
  }
};

ws.onerror = (err) => {
  console.error('ws error:', err);
};

ws.onclose = () => {
  console.log('broadcaster ws closed');

  if (localStream) {
    for (const track of localStream.getTracks()) {
      try {
        track.stop();
      } catch (err) {
        console.warn('track stop error:', err);
      }
    }
  }

  if (localVideo) {
    localVideo.srcObject = null;
  }
};
// SIS #4 load test: an open-model ramp against the gRPC API in kind, to drive the HPA.
// Requests arrive at a scheduled rate (ramping-arrival-rate) whether or not earlier ones have
// finished, so a saturated service shows up as latency and errors, not as a lower request rate
// (coordinated omission, SIS #2). Mix: 60 % GetTop, 25 % GetPlayerStanding, 15 % SubmitScore.
import grpc from 'k6/net/grpc';
import { check } from 'k6';

const TARGET = __ENV.TARGET || 'localhost:30051';
const BASE_RATE = Number(__ENV.BASE_RATE || 300);
const PEAK_RATE = Number(__ENV.PEAK_RATE || 3000);
// Seconds per "minute" of the plan: 60 for the real run, less for a quick check of the script.
const MINUTE = Number(__ENV.MINUTE_SECONDS || 60);
const PLAYERS = 5000;
const GAME = 'k8s';

const client = new grpc.Client();
client.load(['../../proto'], 'leaderboard/v1/leaderboard.proto');

export const options = {
  setupTimeout: '120s',
  scenarios: {
    ramp: {
      executor: 'ramping-arrival-rate',
      startRate: BASE_RATE,
      timeUnit: '1s',
      // Each VU holds its own gRPC connection. A gateway or game server keeps a small pool of
      // long-lived connections; without a cap, k6 adds VUs (and connections) whenever latency
      // grows, up to thousands, and the test measures connection storms instead of requests
      // (the first two runs). Past 120 busy VUs k6 drops iterations and reports them.
      preAllocatedVUs: 60,
      maxVUs: 120,
      stages: [
        { target: BASE_RATE, duration: `${MINUTE}s` },  // baseline at the minimum of 2 pods
        { target: PEAK_RATE, duration: `${3 * MINUTE}s` },  // the ramp the autoscaler must follow
        { target: PEAK_RATE, duration: `${3 * MINUTE}s` },  // the peak, held
        { target: BASE_RATE, duration: `${MINUTE}s` },  // the end of the spike
        { target: BASE_RATE, duration: `${2 * MINUTE}s` },  // scale-down after the stabilisation window
      ],
    },
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

let connected = false;

// Connects on the first call of the VU and again after UNAVAILABLE: the server closes every
// connection after max_connection_age (to rebalance over new pods) and a pod may go away.
function connect() {
  if (!connected) {
    client.connect(TARGET, { plaintext: true, timeout: '5s' });
    connected = true;
  }
}

function reconnectAfter(response) {
  if (response && response.status === grpc.StatusUnavailable) {
    client.close();
    connected = false;
  }
}

function playedAt() {
  return new Date().toISOString();
}

// Every player gets a score first, so GetPlayerStanding finds them all.
export function setup() {
  client.connect(TARGET, { plaintext: true, timeout: '5s' });
  for (let user = 1; user <= PLAYERS; user++) {
    client.invoke('leaderboard.v1.LeaderboardService/SubmitScore', {
      game_id: GAME,
      match_id: `seed-${Date.now()}-${user}`,
      user_id: user,
      score: (user * 7919) % 100000,
      played_at: playedAt(),
    });
  }
  client.close();
}

export default function () {
  connect();
  const draw = Math.random();
  const params = { timeout: '1s' };
  let response;
  if (draw < 0.6) {
    response = client.invoke(
      'leaderboard.v1.LeaderboardService/GetTop',
      { game_id: GAME, window: 'WINDOW_DAILY', limit: 100 },
      params,
    );
  } else if (draw < 0.85) {
    response = client.invoke(
      'leaderboard.v1.LeaderboardService/GetPlayerStanding',
      { game_id: GAME, window: 'WINDOW_DAILY', user_id: 1 + Math.floor(Math.random() * PLAYERS) },
      params,
    );
  } else {
    response = client.invoke(
      'leaderboard.v1.LeaderboardService/SubmitScore',
      {
        game_id: GAME,
        match_id: `${__VU}-${__ITER}-${Date.now()}`,
        user_id: 1 + Math.floor(Math.random() * PLAYERS),
        score: Math.floor(Math.random() * 100000),
        played_at: playedAt(),
      },
      params,
    );
  }
  check(response, { 'status is OK': (r) => r && r.status === grpc.StatusOK });
  reconnectAfter(response);
}

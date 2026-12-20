// Stands in for ticket-service and order-service while auction-close.js drives
// auction-service on its own. Settling a lot calls both; without something to answer, the
// saga fails and the run ends with a lot that has a winner and no order.
//
// It answers the three calls the settlement saga makes and prints each order it is asked to
// create, which is the amount the lot actually went for.
//
//   node loadtest/settlement-stub.mjs [port]      (default 18090)
import { createServer } from 'node:http';

const port = Number(process.argv[2] || 18090);
let reservations = 0;
let orders = 0;

createServer((req, res) => {
  let body = '';
  req.on('data', (chunk) => { body += chunk; });
  req.on('end', () => {
    const ok = (data) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ code: 200, message: 'stub', data }));
    };
    if (req.method === 'POST' && req.url === '/api/tickets/internal/settle-reserve') {
      ok({ reservationId: ++reservations });
    } else if (req.method === 'POST' && req.url === '/api/tickets/internal/settle-release') {
      ok(null);
    } else if (req.method === 'POST' && req.url === '/api/orders/internal/auction') {
      console.log(`order requested: ${body}`);
      ok({ orderId: ++orders });
    } else {
      res.writeHead(404);
      res.end();
    }
  });
}).listen(port, '127.0.0.1', () => console.log(`settlement stub listening on 127.0.0.1:${port}`));

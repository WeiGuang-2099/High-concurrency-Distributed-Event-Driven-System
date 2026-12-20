/**
 * True in a demo build (`vite --mode demo`): there is no backend, and src/demo answers the API
 * calls and plays the other bidders inside the browser. A build-time constant, so the demo
 * code is left out of a normal build.
 */
export const IS_DEMO = import.meta.env.VITE_DEMO === '1';

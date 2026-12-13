import init, { register_gloo, register_yew, serve } from './worker/aktor_workers.js';

await init();

switch (location.search) {
    case '?aktor': await serve(); break;
    case '?gloo': register_gloo(); break;
    case '?yew': register_yew(); break;
    default: throw new Error(location.href);
}

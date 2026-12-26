await new Promise(resolve => setTimeout(resolve, 8000));

export {
    default, __aktor_thread_next, __aktor_thread_rest, __aktor_thread_run, __aktor_thread_withdraw,
} from './pkg/aktor_thread_proof.js';

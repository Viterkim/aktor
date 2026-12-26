// Keeps the buffer itself and no copy, so later we can see if somebody wiped it.
const seen = [];

export function spy(way, buffer) {
    if (!(buffer instanceof ArrayBuffer) || buffer.byteLength === 0) return;

    const text = String.fromCharCode(...new Uint8Array(buffer)).replace(/[^ -~]/g, '.');
    seen.push({ way, text, buffer });
}

// `swap` gives a key back with every byte `^ 1`.
export function frames() {
    return seen.map(({ way, text, buffer }) => {
        const [, plain, swapped] = text.match(/SECRET-(\d)|RDBSDU,(\d)/) ?? [];
        const secret = plain ? Number(plain) : swapped ? Number(swapped) ^ 1 : 0;
        const wiped = buffer.byteLength > 0 && new Uint8Array(buffer).every(byte => byte === 0);

        return { way, text, secret, wiped };
    });
}

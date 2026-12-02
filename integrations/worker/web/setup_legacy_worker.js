// A bootstrap that announces Ready before getting the page's config.
postMessage(new Uint8Array([1, 0, 0, 0, 32, 64]).buffer);

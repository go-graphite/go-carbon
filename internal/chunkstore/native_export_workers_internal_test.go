package chunkstore

// Let external codec tests vary the worker count on exactly the same pin.
var WriteNativeWindowWithWorkersForTest = (*NativeSource).writeWindow

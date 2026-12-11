package v2part

// MaxNameBytes is the largest canonical metric identity a part key can store.
const MaxNameBytes = 1 << 20

// ID is the exact canonical metric name, shared across replicas.
type ID string

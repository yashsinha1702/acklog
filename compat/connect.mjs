// Connects a real, unmodified Kafka client (kafkajs) to the broker.
//
//   node connect.mjs                    uses 127.0.0.1:9092
//   node connect.mjs 127.0.0.1:9093     another address
//   node connect.mjs --debug            also prints every request and response
import { Kafka, logLevel } from 'kafkajs'

const args = process.argv.slice(2)
const debug = args.includes('--debug')
const address = args.find((arg) => !arg.startsWith('--')) ?? '127.0.0.1:9092'

const kafka = new Kafka({
  clientId: 'compat-check',
  brokers: [address],
  logLevel: debug ? logLevel.DEBUG : logLevel.NOTHING,
  retry: { retries: 0 }, // fail right away instead of retrying
})

const admin = kafka.admin()
try {
  // connect() opens the TCP connection and sends ApiVersions. It only
  // succeeds if kafkajs could read the broker's answer.
  await admin.connect()
  console.log(`OK: kafkajs connected to ${address} and finished its handshake`)
  await admin.disconnect()
} catch (error) {
  console.error(`FAILED: ${error.message}`)
  process.exit(1)
}

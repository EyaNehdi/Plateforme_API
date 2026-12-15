// Validators built from the Kafka event contract (kafka/contracts/events/*.schema.json),
// the same files the Python tests and Spark follow.
const fs = require('fs');
const path = require('path');
const Ajv2020 = require('ajv/dist/2020');
const addFormats = require('ajv-formats');

const DIR = path.join(__dirname, '../../../kafka/contracts/events');
const ajv = new Ajv2020({ allErrors: true, strict: false });
addFormats(ajv);

const load = (name) => JSON.parse(fs.readFileSync(path.join(DIR, `${name}.schema.json`), 'utf8'));
const envelopeValidator = ajv.compile(load('envelope'));

function check(validator, data) {
  if (validator(data)) return [];
  return validator.errors.map((e) => `${e.instancePath || '/'} ${e.message}`);
}

const topics = new Map(); // topic -> { types, validator }, compiled once
function topicContract(topic) {
  if (!topics.has(topic)) {
    const schema = load(topic);
    topics.set(topic, { types: schema['x-event-types'], validator: ajv.compile(schema) });
  }
  return topics.get(topic);
}

// Returns the list of problems of one event published in topic (empty = valid)
function contractErrors(topic, event) {
  const { types, validator } = topicContract(topic);
  const errors = check(envelopeValidator, event);
  if (!types.includes(event.event_type)) errors.push(`${event.event_type} not allowed in ${topic}`);
  if (!event.occurred_at.endsWith('Z')) errors.push('occurred_at must be UTC with a Z');
  return errors.concat(check(validator, event.payload));
}

module.exports = { contractErrors };

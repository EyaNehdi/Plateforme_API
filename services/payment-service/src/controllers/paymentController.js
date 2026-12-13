const paymentService = require('../services/paymentService');

async function create(req, res) {
  const { created, payment } = await paymentService.pay(req.body.orderId, req.body.amountCents);
  res.status(created ? 201 : 200).json(payment);
}

async function list(req, res) {
  const orderId = req.query.orderId !== undefined ? Number(req.query.orderId) : undefined;
  const limit = Number(req.query.limit || 20);
  res.json(await paymentService.list({ orderId, limit }));
}

async function getOne(req, res) {
  res.json(await paymentService.getById(Number(req.params.id)));
}

module.exports = { create, list, getOne };

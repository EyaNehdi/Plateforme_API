const orderService = require('../services/orderService');

async function create(req, res) {
  const { created, order } = await orderService.createOrder({
    customerId: req.body.customerId,
    items: req.body.items,
    idempotencyKey: req.get('Idempotency-Key'),
  });
  res.status(created ? 201 : 200).json(order);
}

async function list(req, res) {
  res.json(await orderService.listOrders({ status: req.query.status, limit: Number(req.query.limit || 20) }));
}

async function getOne(req, res) {
  res.json(await orderService.getOrder(Number(req.params.id)));
}

async function updateStatus(req, res) {
  res.json(await orderService.updateStatus(Number(req.params.id), req.body.status));
}

async function customers(req, res) {
  res.json(await orderService.listCustomers());
}

module.exports = { create, list, getOne, updateStatus, customers };

const stockService = require('../services/stockService');

async function list(req, res) {
  const maxQuantity = req.query.maxQuantity !== undefined ? Number(req.query.maxQuantity) : undefined;
  res.json(await stockService.listStock({ maxQuantity }));
}

async function getOne(req, res) {
  res.json(await stockService.getStock(Number(req.params.productId)));
}

async function create(req, res) {
  res.status(201).json(await stockService.createStock(req.body));
}

async function update(req, res) {
  res.json(await stockService.updateStock(Number(req.params.productId), req.body));
}

async function remove(req, res) {
  await stockService.deleteStock(Number(req.params.productId));
  res.status(204).end();
}

async function reserve(req, res) {
  const { created, reservation } = await stockService.reserve(req.body.orderId, req.body.items);
  res.status(created ? 201 : 200).json(reservation);
}

async function release(req, res) {
  res.json(await stockService.release(req.body.orderId));
}

async function confirm(req, res) {
  res.json(await stockService.confirm(req.body.orderId));
}

module.exports = { list, getOne, create, update, remove, reserve, release, confirm };

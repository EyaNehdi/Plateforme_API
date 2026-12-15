const { Router } = require('express');
const { requireRole } = require('./security/auth');
const stock = require('./controllers/stockController');
const warehouses = require('./controllers/warehouseController');

// Same roles as x-roles in contracts/inventory.v1.yaml
const readStock = requireRole('admin', 'catalog_manager', 'analyst', 'logistics', 'service_account');
const writeStock = requireRole('admin', 'logistics', 'service_account');
const reservations = requireRole('admin', 'service_account');

const router = Router();

router.get('/v1/stock', readStock, stock.list);
router.post('/v1/stock', writeStock, stock.create);
router.post('/v1/stock/reserve', reservations, stock.reserve);
router.post('/v1/stock/release', reservations, stock.release);
router.post('/v1/stock/confirm', reservations, stock.confirm);
router.get('/v1/stock/:productId', readStock, stock.getOne);
router.delete('/v1/stock/:productId', reservations, stock.remove);
router.put('/v1/inventory/:productId', writeStock, stock.update);
router.get('/v1/warehouses', requireRole('admin', 'analyst', 'logistics'), warehouses.list);

module.exports = router;

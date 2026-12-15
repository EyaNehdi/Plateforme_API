const { Router } = require('express');
const { requireRole } = require('./security/auth');
const orders = require('./controllers/orderController');

// Same roles as x-roles in contracts/orders.v1.yaml
const readOrders = requireRole('admin', 'analyst', 'logistics', 'service_account');

const router = Router();

router.post('/v1/orders', requireRole('admin', 'service_account'), orders.create);
router.get('/v1/orders', readOrders, orders.list);
router.get('/v1/orders/stats', requireRole('admin', 'catalog_manager', 'analyst', 'logistics'), orders.stats);
router.get('/v1/orders/:id', readOrders, orders.getOne);
router.patch('/v1/orders/:id/status', requireRole('admin'), orders.updateStatus);
router.get('/v1/customers', requireRole('admin', 'service_account'), orders.customers);

module.exports = router;

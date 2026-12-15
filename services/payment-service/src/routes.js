const { Router } = require('express');
const { requireRole } = require('./security/auth');
const payments = require('./controllers/paymentController');

// Same roles as x-roles in contracts/payments.v1.yaml: only services record a payment
const router = Router();

router.post('/v1/payments', requireRole('service_account'), payments.create);
router.get('/v1/payments', requireRole('admin', 'service_account'), payments.list);
router.get('/v1/payments/:id', requireRole('admin', 'service_account'), payments.getOne);

module.exports = router;

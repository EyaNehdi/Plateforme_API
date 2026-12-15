const { Router } = require('express');
const { requireRole } = require('./security/auth');
const dashboard = require('./controllers/dashboardController');

// Same roles as x-roles in contracts/dashboard.v1.yaml ("Voir le tableau de bord")
const SCREEN = ['admin', 'catalog_manager', 'analyst', 'logistics'];
const router = Router();

router.get('/v1/dashboard/summary', requireRole(...SCREEN), dashboard.summary);
router.get('/v1/dashboard/alerts', requireRole(...SCREEN), dashboard.alerts);
router.get('/v1/dashboard/stream', requireRole(...SCREEN), dashboard.stream);

module.exports = router;

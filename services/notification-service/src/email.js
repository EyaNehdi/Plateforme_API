// Builds the confirmation email of a paid order. Pure function: tested without SMTP or Kafka.
const euros = (cents) =>
  (cents / 100).toLocaleString('fr-FR', { style: 'currency', currency: 'EUR' }).replace(/\u202f|\u00a0/g, ' ');

const escapeHtml = (text) =>
  String(text).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);

// order: { id, totalCents, items: [{ productId, quantity, unitPriceCents }] }
// customer: { name, email }   names: Map productId -> product name
function buildConfirmationEmail(order, customer, names) {
  const lines = order.items.map((item) => ({
    name: names.get(Number(item.productId)) || `Produit ${item.productId}`,
    quantity: item.quantity,
    total: item.quantity * item.unitPriceCents,
  }));

  const subject = `Market : confirmation de votre commande n° ${order.id}`;
  const text = [
    `Bonjour ${customer.name},`,
    '',
    `Votre paiement est accepté, votre commande n° ${order.id} est confirmée.`,
    '',
    ...lines.map((l) => `- ${l.name} x ${l.quantity} : ${euros(l.total)}`),
    '',
    `Total payé : ${euros(order.totalCents)}`,
    '',
    'Merci pour votre achat,',
    "L'équipe Market",
  ].join('\n');

  const rows = lines
    .map((l) => `<tr><td>${escapeHtml(l.name)}</td><td align="center">${l.quantity}</td><td align="right">${euros(l.total)}</td></tr>`)
    .join('');
  const html = `<p>Bonjour ${escapeHtml(customer.name)},</p>
<p>Votre paiement est accepté, votre commande <b>n° ${order.id}</b> est confirmée.</p>
<table cellpadding="6" style="border-collapse:collapse">
<tr><th align="left">Article</th><th>Quantité</th><th align="right">Montant</th></tr>${rows}
<tr><td colspan="2"><b>Total payé</b></td><td align="right"><b>${euros(order.totalCents)}</b></td></tr>
</table>
<p>Merci pour votre achat,<br>L'équipe Market</p>`;

  return { to: `${customer.name} <${customer.email}>`, subject, text, html };
}

module.exports = { buildConfirmationEmail, euros };

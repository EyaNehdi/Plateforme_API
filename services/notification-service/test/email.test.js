const { buildConfirmationEmail, euros } = require('../src/email');

const order = {
  id: 276,
  totalCents: 11900,
  items: [
    { productId: 1, quantity: 1, unitPriceCents: 6900 },
    { productId: 9, quantity: 2, unitPriceCents: 2500 },
  ],
};
const customer = { name: 'Claire Martin', email: 'claire@example.test' };
const names = new Map([[1, 'Fosse - Nuit Électrique'], [9, 'T-shirt <tour>']]);

test('formats cents as euros', () => {
  expect(euros(6900)).toBe('69,00 €');
});

test('the email lists every line and the total paid', () => {
  const mail = buildConfirmationEmail(order, customer, names);
  expect(mail.to).toBe('Claire Martin <claire@example.test>');
  expect(mail.subject).toContain('276');
  expect(mail.text).toContain('Fosse - Nuit Électrique x 1 : 69,00 €');
  expect(mail.text).toContain('T-shirt <tour> x 2 : 50,00 €');
  expect(mail.text).toContain('Total payé : 119,00 €');
});

test('product names are escaped in the HTML part', () => {
  const mail = buildConfirmationEmail(order, customer, names);
  expect(mail.html).toContain('T-shirt &lt;tour&gt;');
  expect(mail.html).not.toContain('<tour>');
});

test('an unknown product still gets a line', () => {
  const mail = buildConfirmationEmail(order, customer, new Map());
  expect(mail.text).toContain('Produit 9 x 2');
});

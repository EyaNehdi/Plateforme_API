import { gql } from "services/api";

const FIELDS = "productId name category priceCents status tags description attributes indexedAt";

export const listProducts = (filter = {}) =>
  gql(`query($filter: ProductFilter) { products(filter: $filter, limit: 200) { ${FIELDS} } }`, {
    filter,
  }).then((d) => d.products);

export const productsByIds = (ids) =>
  ids.length
    ? gql(`query($ids: [Int!]!) { productsByIds(productIds: $ids) { ${FIELDS} } }`, { ids }).then(
        (d) => d.productsByIds
      )
    : Promise.resolve([]);

export const createProduct = (input) =>
  gql(`mutation($input: CreateProductInput!) { createProduct(input: $input) { ${FIELDS} } }`, {
    input,
  }).then((d) => d.createProduct);

export const updateProduct = (productId, input) =>
  gql(
    `mutation($id: Int!, $input: UpdateProductInput!) { updateProduct(productId: $id, input: $input) { ${FIELDS} } }`,
    { id: productId, input }
  ).then((d) => d.updateProduct);

export const archiveProduct = (productId) =>
  gql(`mutation($id: Int!) { archiveProduct(productId: $id) { productId status } }`, {
    id: productId,
  });

export const deleteProduct = (productId) =>
  gql(`mutation($id: Int!) { deleteProduct(productId: $id) }`, { id: productId });

// name of each product, for the screens that only get product ids
export const nameMap = (products) => Object.fromEntries(products.map((p) => [p.productId, p.name]));

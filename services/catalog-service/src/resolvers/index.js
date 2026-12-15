const { JSONResolver, DateTimeResolver } = require('graphql-scalars');
const productService = require('../services/productService');
const { requireRole, READERS, WRITERS } = require('../security/auth');

// Roles as written at the top of contracts/catalog.v1.graphql
const resolvers = {
  JSON: JSONResolver,
  DateTime: DateTimeResolver,

  Query: {
    products: (_, { filter, limit, offset }, ctx) => {
      requireRole(ctx, 'query products', READERS);
      return productService.list(filter || {}, limit, offset);
    },
    product: (_, { productId }, ctx) => {
      requireRole(ctx, 'query product', READERS);
      return productService.getOne(productId);
    },
    productsByIds: (_, { productIds }, ctx) => {
      requireRole(ctx, 'query productsByIds', READERS);
      return productService.getMany(productIds);
    },
  },

  Mutation: {
    createProduct: (_, { input }, ctx) => {
      requireRole(ctx, 'mutation createProduct', WRITERS);
      return productService.create(input);
    },
    updateProduct: (_, { productId, input }, ctx) => {
      requireRole(ctx, 'mutation updateProduct', WRITERS);
      return productService.update(productId, input);
    },
    archiveProduct: (_, { productId }, ctx) => {
      requireRole(ctx, 'mutation archiveProduct', WRITERS);
      return productService.archive(productId);
    },
    deleteProduct: (_, { productId }, ctx) => {
      requireRole(ctx, 'mutation deleteProduct', WRITERS);
      return productService.remove(productId);
    },
  },
};

module.exports = resolvers;

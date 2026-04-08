interface Env {
  BUNDLES_BUCKET: R2Bucket;
}

export const onRequest: PagesFunction<Env> = async (context) => {
  const { params, env } = context;

  // params.catchall is the path after /bundles/ — may be a single filename
  // or a nested path. R2 keys are stored with the bundles/ prefix, so we
  // reconstruct the full key here.
  const catchall = params.catchall;
  const suffix = Array.isArray(catchall) ? catchall.join("/") : catchall;
  const r2Key = `bundles/${suffix}`;

  const object = await env.BUNDLES_BUCKET.get(r2Key);

  if (!object) {
    return new Response("Not Found", { status: 404 });
  }

  const headers = new Headers();
  object.writeHttpMetadata(headers);
  headers.set("etag", object.httpEtag);
  // Allow caching at the edge and in browsers for 1 hour
  headers.set("cache-control", "public, max-age=3600, s-maxage=3600");

  return new Response(object.body, { headers });
};

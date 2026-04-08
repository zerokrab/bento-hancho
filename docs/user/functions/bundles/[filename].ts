interface Env {
  BUNDLES_BUCKET: R2Bucket;
}

export const onRequest: PagesFunction<Env> = async (context) => {
  const { params, env } = context;
  const filename = params.filename as string;

  const object = await env.BUNDLES_BUCKET.get(filename);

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

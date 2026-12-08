// OneGeoSuite serves its API under /<lang>/ and its UI under /portail/<lang>/ or /explorer/<lang>/
export const oneGeoBaseUrl = (url: string) => {
  const { origin, pathname } = new URL(url)
  const path = pathname
    .replace(/\/(portail|explorer)(\/[a-z]{2})?(\/.*)?$/i, '')
    .replace(/\/[a-z]{2}\/?$/i, '')
    .replace(/\/+$/, '')
  return origin + path
}

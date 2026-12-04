const normalizeUrl = (url) => url?.trim().replace(/\/+$/, "");

const Apiuri = () => normalizeUrl(process.env.REACT_APP_API_URL);

const Socketuri = () => {
  const url = normalizeUrl(
    process.env.REACT_APP_API_SOCKET_URL || process.env.REACT_APP_API_URL,
  );

  if (!url) return "";

  return url.replace(/^wss:/i, "https:").replace(/^ws:/i, "http:");
};

export default { Apiuri, Socketuri };

import requests

class API_Builder:

    def __init__(self, url, endpoint, headers, params):

        self.url = url
        self.endpoint = endpoint
        self.headers = headers
        self.params = params

    def _build_url(self):

        return self.url.rstrip("/") + "/" + self.endpoint.lstrip("/")

    def api_request(self, requestType):

        fullurl = self._build_url()

        if requestType.lower() == "post":

            response = requests.post(
                fullurl,
                headers=self.headers,
                params=self.params,
                timeout=60

            )

            return response

        elif requestType.lower() == "get":

            response = requests.get(
                fullurl,
                headers=self.headers,
                params=self.params,
                timeout=60
            )

            return response

        raise ValueError(f"Unsupported request type: {requestType}")

    def api_fetch_page(self, page_params_name, page_number: int):

        params = dict(self.params)

        params[page_params_name] = page_number

        fullurl = self._build_url()

        response = requests.get(
            fullurl,
            headers=self.headers,
            params=params,
            timeout=60

        )

        response.raise_for_status()
        return response.json()

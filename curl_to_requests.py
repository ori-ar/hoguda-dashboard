import requests

url = "https://smartstore.naver.com/i/v2/channels/2sWDxnQJGQBao5LbDrebY/visit"

headers = {
    "accept": "application/json, text/plain, */*",
    "accept-language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
    "baggage": (
        "sentry-environment=production,"
        "sentry-release=20260826123850-production-smartstore-pc,"
        "sentry-trace_id=34c7d622c3dd4b68ba978797c080f864"
    ),
    "priority": "u=1, i",
    "referer": "https://smartstore.naver.com/lcmall4166",
    "sec-ch-ua": '"Not=A?Brand";v="99", "Google Chrome";v="151", "Chromium";v="151"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
    "sentry-trace": "34c7d622c3dd4b68ba978797c080f864-b7d301eab2b0d938",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/151.0.0.0 Safari/537.36"
    ),
    "x-client-lct": "/lcmall4166",
    "x-client-rtk": "t21:6ApXtCkFSC5GpRnncjURQsEXe9UJPvbhabb_otfFfag",
    "x-client-rts": "1788010309448",
    "x-client-version": "20260826123850",
    "x-service-type": "NONE",
}

cookies = {
    "NAC": "yUqKBAx60GGO",
    "NNB": "LNZ2UDJNDLUGS",
    "_fwb": "36khdwM6R2IqHSe6We7E3R.1778561353120",
    "cto_bundle": (
        "4ZCrAl9vbGI1WFg1V2NtQkVuJTJGRDlxb3NkRHhMTkJmQUZZTkRjVmxSVjJqJTJCZFVqS0dDJTJGcjRCbWZVRnFsbWpLZXoyJTJGOHcy"
        "NlRYeVJaekFJUXdpUnlYOHFpJTJGYzAyV0lMWld4bGNlS0JTSzJWJTJCa2lXeXBEYWFQTktoQkdqcHlXMGNFYlRiODZSRW4lMkJrOG51"
        "NnNzJTJCJTJCYURsYVg0S3clM0QlM0Q"
    ),
    "NACT": "1",
    "nstore_session": "drI55hjbKl16MzF/4ZNatdN6",
    "_fbp": "fb.1.1787966670689.641326109346085246",
    "SRT30": "1788010282",
    "SRT5": "1788010282",
    "BUC": "AbnM27W4aqp_9FxghNTj2VkF8y2NGgM71PiPlP4Zl6o=",
    "nid_inf": "-1338622115",
    "NID_AUT": "J23oj39BK1bFCGPXy8wYryOL8P7sxCF/uzBtY3k74WtwLLHziq07ooFxvyP3uKuw",
    "NID_SES": (
        "AAAB2HemxNmRAXVUJMsLcLsWlshWc5yK8TTQkPT6D8n3tdSJlFHy6F9ya2ByNkyJsnC3q1H5hAFOw4LJOc7cT/iwWDSwvOCTLmA+"
        "vdw61rDyRbat4118EWpHxsXyDwAHjFKoFBFuAfKBbWG16va2YWrYc5iFnrr9Xv3WebkId95eUaPTiBKNfWUu2GCNN7lar48VaHqn5xsX5"
        "P+yI7kZxhyjUnyI1rJc5gLF7Cjhpkb6VaZxu9q0nFHQqsyWmzCdZHTZ5A5NiGHpfut8tQHn1GXq1s2OTg0dZXSlrrd6DoodyEv/SbP08Dw"
        "d3styGyFHr4xRuHBDC1VYbM1H8JM+5VHTGhpw1SAPUiAs7gXRG9rcVKoke6k8ZnNQF4KqXQtI8ZAyD+x1JCjM2AhgnRlDOM0F5as6meSC"
        "BYpek6jiTZFL/7xR4YiXhZx20u5Bs/yyOCzO6hJ24A+YgJ4g6FGDbyTPhIcGTwuQA0HT5OoQhyJlM/yuiOTqUIbClio/kVdlqzdZP0U2r"
        "xyyNYHcDK6VkwuYUF6NymhQeBRlt+fI5F6cejg8ijJBtxGvwY36wfXKEuGk0H/EjmgEdYh+Sj5kTHgPOfjUZfwst6Yy1/B1fdkLpiQYaB"
        "u16ryww0/zRmK7M5y+PA=="
    ),
}

response = requests.get(url, headers=headers, cookies=cookies)
response.raise_for_status()

data = response.json()
print(data)

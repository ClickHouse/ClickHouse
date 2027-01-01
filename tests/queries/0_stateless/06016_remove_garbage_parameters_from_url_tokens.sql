-- Pre-signed AWS URLs (made up). `X-Amz-Credential` is an access key ID with a scope after it, `X-Amz-Security-Token`
-- is percent-encoded base64, `X-Amz-Signature` is hex.
SELECT removeGarbageParametersFromURL('https://analytics-raw-data.s3.eu-central-1.amazonaws.com/events/2026/12/03/part-00017.parquet?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIA4Q7ZPN2XKRBM6TVD%2F20261203%2Feu-central-1%2Fs3%2Faws4_request&X-Amz-Date=20261203T170612Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Amz-Signature=3f9a1c7e5b2d8046e1a9c3b7f05d2e8a6c4b1f9e7d3a5c08b2e6f4a1d9c7b3e5');
SELECT removeGarbageParametersFromURL('https://analytics-raw-data.s3.eu-central-1.amazonaws.com/events/2026/12/03/part-00017.parquet?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=ASIAHNY0OH7JHLJ36NOU%2F20261203%2Feu-central-1%2Fs3%2Faws4_request&X-Amz-Date=20261203T171004Z&X-Amz-Expires=3600&X-Amz-Security-Token=IQoJb3JpZ2luX2VjEAHgm4LfuSZZUSZEc0INrpSGoJeHoIul9UGuOjER%2BaxnWURcZzOGbo2uwsfLouauaTEIwZooaYo8FImuyXF7DeRpVahkkRjAai6ZKH2PM4qU0E16pWE4HUHtkkx2X960srL9w3ALSdfvhVGSpV%2FfqZUd9AOneIAOkyafBNnDKK3runNtzsL304fAlJuu5ooJ8D17CRQfVIUK623y%2BstQ2VJdmB06hVuAjI%2B%2F16C%2B3ZSVp7eSctO2kbT5JbSQpaDH5wXkxCW73Np7pVafXscHpzLknXRGtdJJX8A%2BQf9CMcIPAt6zmOqOMbuwDHoVhsWCXQ7iYQoxTGA%2BFqHOIKsHRZ0aodLwv9Zna7ILn79QmOqNTzx8mQgB6jaGJvZm7leRDUzDqLB72Jg3EeLmhICPdMQ4%2FcK61CD1%2FJoYPAAvJLXWLYv5tBFGrpekW0LWAeTpPCBZf8XVRMq1jFq%2FSrntL0JXYpa%2FCOKHsr3BOlpdJO%2B7ur6iHv6NOXsMQt3pyBogOiaUB6lKd0cCFKo30dAhc9R9456YZux3LSyvl7VmvBEowjgvV%2FLq2sfCixlXQLASs7REMfc8%2Bv8ZYPrZhAFC%2FQjnwvsFVhRZlB04GTjKDv6PE4%2BRrJOzfeRReWtTVSP8DFKxyx6Pcrj5irgt78gpXblUbsJPKl78ZnZFzw6H8OXdowXAhQGV6eAD5Mdrzd9jOto27mGylV89VqemJWhuxLrAms7wHU2aKgO2dirmZMuxYYI%2FgQ%2FeG0hOxcOsRgRfFpLqrTyTe7tk%2Bhkgje60R%2FAExICn6jw%2FNeM87g4v4ftvdMwICV0U%2BRhDxDwuSetneq%2F8fJjx7lmMHJXKoie9Smq61N1c4miP%2F%2BQg3u2OO2CqYbCOk2SJo3TAwOGdlhKQk8LWKoEW5JQiIl%2Fyr%2FQrvj4sAQf1VywQLf2kX7cRCXanEMk4IbgEJXSYlcJPlweK9zygSQ8ozzhpV8RUYa1ktfERsHC7jxA%2Fb5H6sXCA%2FP2OMqWESNhkAfcJGDOx%2FZfGFgx52hEmQi16Rno0%2BKYj96FpXM3yYJD1gcJOLKKQLNCIZyqX1ZuTO7sCDy9IrbBZRWDjVEUbMCxmbFxgNoCHCF1JP%2Fx9q%2BbKidCJnmaRltfbl15RgRVi%2FASrCtwkQ6Ba4XFIaeW1XDz00DyN%2FVjZDeJop78ZkOGlPob8jysY%2BO8bN15L&X-Amz-SignedHeaders=host');

-- Values are percent-decoded for the check: `%2B`, `%2F` and `%3D` of base64 in both cases of the hex digits,
-- an escaped letter, `%2E` between the parts of a JWT.
SELECT removeGarbageParametersFromURL(arrayJoin([
    'https://example.com/?a=1&sig=q3Cx9%2BLm%2F2RtWv8kZp4N7A%3D%3D&b=2',
    'https://example.com/?a=1&sig=q3Cx9%2bLm%2f2RtWv8kZp4N7A%3d%3d&b=2',
    'https://example.com/?a=1&v=%64Qw4w9WgXcQ&b=2',
    'https://example.com/?a=1&t=eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9%2EeyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ%2ESflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c&b=2'
]));

-- What stays after the decoding: a symbol out of the alphabet, three symbols of padding, invalid and unfinished escape
-- sequences, a value that is too short without the escape sequences, and natural values.
SELECT removeGarbageParametersFromURL(arrayJoin([
    'https://example.com/?a=1&sig=q3Cx9%20Lm%2F2RtWv8kZp4N7A%3D%3D&b=2',
    'https://example.com/?a=1&sig=q3Cx9%2BLm%2F2RtWv8kZp4N7A%3D%3D%3D&b=2',
    'https://example.com/?a=1&sig=q3Cx9%ZZLm%2F2RtWv8kZp4N7A&b=2',
    'https://example.com/?a=1&sig=q3Cx9Lm2RtWv8kZp4N7A%2&b=2',
    'https://example.com/?a=1&sig=q3Cx9Lm2RtWv8kZp4N7A%',
    'https://example.com/?a=1&v=%64Qw4w9WgXc&b=2',
    'https://example.com/?path=%2Faccount%2Fsettings%2Fprofile&next=https%3A%2F%2Fexample.com%2Fa%3Fb%3D1&q=how%20to%20cook%20pasta&type=image%2Fsvg%2Bxml'
]));

-- Access keys and tokens of well-known formats: a prefix, then at least `n` symbols of the alphabet of the token.
-- The symbols here are all the same, so the histogram is far from uniform, and only the format tells that it is a token.
-- With one symbol less the value stays. With one symbol more it stays only for the AWS access key IDs: their length is fixed.
SELECT
    format.1 AS prefix,
    format.3 AS n,
    arrayMap(
        length -> if(removeGarbageParametersFromURL('https://example.com/?a=1&t=' || prefix || repeat(format.2, length) || '&b=2') = 'https://example.com/?a=1&b=2', 'removed', 'kept'),
        [n - 1, n, n + 1]) AS result
FROM
(
    SELECT arrayJoin([
        ('AKIA', 'X', 16), ('ASIA', '7', 16),
        ('sk-', 'x', 32), ('sk-proj-', '-', 40), ('sk-svcacct-', '_', 40), ('sk-admin-', 'x', 40),
        ('sk-ant-', 'x', 40),
        ('ghp_', 'x', 36), ('gho_', 'x', 36), ('ghu_', 'x', 36), ('ghs_', 'x', 36), ('ghr_', 'x', 36), ('github_pat_', '_', 36),
        ('cfk_', 'x', 40), ('cfut_', 'x', 40), ('cfat_', 'x', 40), ('cfoat_', 'x', 40), ('cfast_', 'x', 40),
        ('AIza', '-', 35), ('glpat-', '-', 20), ('xoxb-', '0', 20), ('xoxp-', '0', 20),
        ('sk_live_', 'x', 20), ('sk_test_', 'x', 20), ('rk_live_', 'x', 20), ('rk_test_', 'x', 20),
        ('hf_', 'x', 34), ('npm_', 'x', 36), ('pypi-AgEIcHlwaS5vcmc', '-', 50)]) AS format
);

-- What follows the token does not matter. The symbols have to be of the alphabet of the token: uppercase letters and
-- digits for AWS, no `-` and `_` after `sk-`, `hf_` and `npm_`. The token has to be at the start of the value.
SELECT removeGarbageParametersFromURL(arrayJoin([
    'https://example.com/?a=1&c=AKIAXXXXXXXXXXXXXXXX/20261203/eu-central-1&b=2',
    'https://example.com/?a=1&c=AKIAXXXXXXXXXXXXXXXX%2F20261203%2Feu-central-1&b=2',
    'https://example.com/?a=1&c=' || 'ghp' || '_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx:x-oauth-basic&b=2',
    'https://example.com/?a=1&c=AKIAxxxxxxxxxxxxxxxx&b=2',
    'https://example.com/?a=1&c=sk-xxxxxxxxxxxxxxx-xxxxxxxxxxxxxxxx&b=2',
    'https://example.com/?a=1&c=hf_xxxxxxxxxxxxxxxxx_xxxxxxxxxxxxxxxx&b=2',
    'https://example.com/?a=1&c=npm_xxxxxxxxxxxxxxxxxx-xxxxxxxxxxxxxxxxx&b=2',
    'https://example.com/?a=1&c=key:AKIAXXXXXXXXXXXXXXXX&b=2'
]));

-- The credential of a signed request is the access key ID, or the service account, and the scope. Only AWS has
-- a fixed format of the access key IDs, so the credential is recognized by its end.
SELECT removeGarbageParametersFromURL(arrayJoin([
    'https://storage.example.com/bucket/data.parquet?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=minioadmin%2F20261203%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Expires=3600',
    'https://storage.example.com/bucket/data.parquet?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=minioadmin/20261203/us-east-1/s3/aws4_request&X-Amz-Expires=3600',
    'https://storage.example.com/bucket/data.parquet?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=reader%40example-project.iam.gserviceaccount.com%2F20261203%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Expires=3600',
    'https://example.com/?a=1&q=aws4_request&b=2',
    'https://example.com/?a=1&q=what%20is%20%2Faws4_request%20in%20a%20signature&b=2',
    'https://example.com/?a=1&q=/aws4_requests&b=2'
]));

-- Natural values that start as the tokens do.
SELECT removeGarbageParametersFromURL('https://example.com/?lang=sk-SK&slug=sk-bratislava-apartments-for-rent-in-the-old-town&campaign=ASIAPACIFIC2024SUMMERSALE&ref=hf_spaces_trending_models_this_week_in_machine_learning&var=npm_package_config_registry_default_setting');

-- Made-up tokens with the alphabets and the lengths of the real ones. The prefixes are concatenated, so that
-- secret scanners do not find the tokens in this file.
SELECT removeGarbageParametersFromURL(arrayJoin([
    'https://api.example.com/v1/models?api_key=' || 'sk-' || 'proj-5Xcbdx3C76TCoxQ6S7RqxSEFacn6eQxjBZSb7X_54EEVWWOn2_06xP2uqkWG4rzcIEkZd9ma8sT3BlbkFJyuJy19Pl8h8Tb2dnccz3utVLxD1eyA4qIQIAPZdU1giVgW_Mam_vg8Rx6O_LCM_Sa12112WFM1' || '&limit=10',
    'https://api.example.com/v1/models?api_key=' || 'sk-' || 'bHpo8ENzM4lg7ijqidCTT3BlbkFJnaF8ORz0EYP1iWtixK4e' || '&limit=10',
    'https://api.example.com/v1/models?api_key=' || 'sk-' || 'ant-api03-yOpuOMyeGUovCZjn7HQScedgg9zv1ofXH-oeAjB0tItYAZWG42KtSuMpkgqtRsg1DlcWHWA4cZpH9Sy4kkfOuW5kxxmonAA' || '&limit=10',
    'https://api.example.com/user/repos?access_token=' || 'ghp' || '_HhOSa8LPMU6YiBxYmmOFMiwEqrZdLdpopTxH' || '&per_page=10',
    'https://api.example.com/user/repos?access_token=' || 'github' || '_pat_lluan0c3QVy92E10Lyd7Ho_3rhgWto1LGJQzsquhwhOto18O5mwNdd3c7jyyKi6EkPGN4vQuascFKkJQAf' || '&per_page=10',
    'https://api.example.com/client/v4/zones?token=' || 'cfut' || '_lDsBTd9wWE6xxOL1zLp6yiNmDx6vLlBWyjetAKIF27a10830' || '&per_page=10',
    'https://maps.example.com/maps/api/js?key=' || 'AI' || 'zaxC0vTbDFugLXUa30XBWlLoMjQnxhQerOk9U' || '&callback=initMap'
]));

# 提示词版本对比：v1 → v2

|  | v1 | v2 |
|---|---|---|
| run_id | v1-20261218T063027 | v2-20261218T063701 |
| 模型 | deepseek-flash | deepseek-flash |
| 评测集 | testset_v1@b7cb2034 | testset_v1@b7cb2034 |
| SQL 结果完全一致 | 19.3% | 58.0% |
| 回答包含标准结果 | 69.3% | 72.0% |
| 平均步数 | 4.72 | 4.43 |
| 每题成本 | $0.000425 | $0.000393 |
| 接口报错的题 | 0 | 0 |

## 总体变化

p 值来自 McNemar 精确检验，小于 0.05 表示变化不太可能是随机波动。

| 口径 | 题数 | v1 | v2 | 变好 | 变差 | p 值 |
|---|---|---|---|---|---|---|
| SQL 结果完全一致 | 150 | 29（19%） | 87（58%） | 60 | 2 | 8.5e-16 |
| 　其中编写 v2 时看过的题 | 75 | 14（19%） | 44（59%） | 31 | 1 | 1.5e-08 |
| 　其中没看过的题 | 75 | 15（20%） | 43（57%） | 29 | 1 | 5.8e-08 |
| 回答包含标准结果 | 150 | 104（69%） | 108（72%） | 16 | 12 | 0.57 |
| 　其中没看过的题 | 75 | 51（68%） | 53（71%） | 9 | 7 | 0.8 |

## 按难度和数据库

| bucket | 题数 | v1 | v2 | 变好 | 变差 | p 值 |
|---|---|---|---|---|---|---|
| mini | 45 | 1（2%） | 18（40%） | 17 | 0 | 1.5e-05 |
| moderate | 45 | 13（29%） | 30（67%） | 18 | 1 | 7.6e-05 |
| simple | 60 | 15（25%） | 39（65%） | 25 | 1 | 8e-07 |

| db_id | 题数 | v1 | v2 | 变好 | 变差 | p 值 |
|---|---|---|---|---|---|---|
| formula_1 | 50 | 4（8%） | 22（44%） | 19 | 1 | 4e-05 |
| student_club | 50 | 8（16%） | 34（68%） | 26 | 0 | 3e-08 |
| superhero | 50 | 17（34%） | 31（62%） | 15 | 1 | 0.00052 |

## 未通过的类型

| 类型 | v1 | v2 |
|---|---|---|
| 列不符 | 57 | 15 |
| 只是多查了列 | 40 | 16 |
| 超出步数 | 20 | 3 |
| 行数不对 | 2 | 8 |
| 值不对 | 2 | 21 |

## 变好的题（60）

按 v1 中未通过的类型归类。

### 只是多查了列（29）

- `dev-809` What is the publisher name of the superhero ID 38?
- `dev-806` Provide the eye colour of the superhero who has Karen Beecher-Duncan as their full name.
- `dev-722` What is the colour of Apocalypse's skin?
- `dev-787` What are the race and alignment of Cameron Hicks?
- `dev-808` Find the race of the superhero who weighs 108kg and is 188cm tall.
- `dev-841` Provide the weight and race of the superhero with superhero ID 40.
- `dev-840` List the attribute value of the superhero named Aquababy.
- `dev-783` Provide the eye colours of the heroes whose skin colours are gold.
- `dev-800` Calculate the percentage of superheroes with blue eyes.
- `dev-817` Give the race of the blue-haired male superhero.
- `dev-827` What is the average height of a non-human superhero in Dark Horse Comics?
- `dev-1438` Please indicate the college of the person whose first name is Katy with the link to the major "rec1N0upiVLy5es…
- `dev-1374` How many events did the member with the phone number "954-555-6240" attend?
- `dev-1409` Mention the total expense used on 8/20/2019.
- `dev-1411` State what kind of expenses that Sacha Harrison incurred?
- `dev-1397` On average, how much did the Student_Club spend on food for the typical event in the past?
- `dev-1393` Provide the full name and email address of the Student_Club's Secretary.
- `dev-1462` What category was budgeted for the 'January Speaker' event and how much was the amount budgeted for that categ…
- `dev-1469` Which student has the hometown of Lincolnton, North Carolina with the zip code of 28092? List their full name …
- `dev-1335` How much did the Student_Club members spend on advertisement in September Meeting?
- `dev-1400` Among all events hold by the Student_Club in 2019, find the percentage share of events related to 'Community S…
- `dev-1439` Please list the phone numbers of the members who majored in business at the College of Agriculture and Applied…
- `dev-850` Please give the name of the race held on the circuits in Germany.
- `dev-1018` What was the average time in milliseconds Lewis Hamilton spent at a pit stop during Formula_1 races?
- `dev-957` How many Italian drivers haven't finished the race?
- `dev-1019` What is the average lap time in milliseconds of all the lap records set on the various circuits in Italy?
- `dev-933` What was Lewis Hamilton's final rank in the 2008 Chinese Grand Prix?
- `mini-287` I'm writing a qualifying report. Can you give me the driver codes of all drivers who set a time in the third q…
- `mini-289` I'm writing a retrospective on the 2017 Italian Grand Prix at Monza. For the Q3 session of that race's qualify…

### 列不符（21）

- `dev-732` Which publisher published the slowest superhero?
- `dev-766` What is the hero's full name with the highest attribute in strength?
- `dev-740` How many female superheroes have a strength value of 100?
- `dev-1369` Which event has the highest budget amount?
- `dev-1343` With the biggest budget for the "Food", what was the remaining of it?
- `dev-1392` Indicate the top source of funds received in September 2019 based on their amount.
- `dev-1313` How many students in the Student_Club are from the College of Engineering?
- `dev-1314` Please list the full names of the students in the Student_Club that come from the Art and Design Department.
- `dev-1324` What is the average attendance of meetings in 2020?
- `mini-298` What is the ratio of the Advertisement budget for the Yearly Kickoff meeting to that for the October Meeting?
- `mini-308` How many majors offered by the college that offers Tyler Hewitt's major currently have no enrolled members in …
- `dev-862` For the Bahrain Grand Prix in 2007, how many drivers not finished the game?
- `dev-886` Which year has the most number of races?
- `dev-942` What is the average fastest lap time in seconds for Lewis Hamilton in all the Formula_1 races?
- `dev-940` Among the drivers that finished the race in the 2008 Chinese Grand Prix, how many of them have participated in…
- `dev-869` For the constructor which got the highest point in the race No. 9 , what is its introduction website?
- `mini-284` For the 2017 Italian Grand Prix, who set the fastest lap time in Q3 (the final qualifying session), and what w…
- `mini-277` For the 1995 season (races held in the calendar year 1995), how many drivers set a Q1 lap time of more than tw…
- `mini-262` For qualifying at the 2017 Italian Grand Prix, how many drivers set a time in the second qualifying session (Q…
- `mini-273` I'm writing a piece about how the same common forenames recur across Formula 1 history. Could you tell me how …
- `mini-257` I'm writing a recap of the 2017 Italian Grand Prix and want to credit the country of the quickest driver in th…

### 超出步数（9）

- `dev-1432` Among the members with t-shirt size of medium, what is the percentage of the amount 50 received by the Student…
- `dev-1321` How many events of the Student_Club did Sacha Harrison attend in 2019?
- `mini-330` I'm putting together the end-of-term spending review. Who bought the most different kinds of items in October …
- `mini-305` I'm putting together a financial overview for the college that houses the Electrical and Computer Engineering …
- `mini-327` I'm wrapping up the October Meeting and need the final numbers broken down by what we actually bought, not jus…
- `mini-319` I'm reviewing member engagement for our club's events in MU 215. Can you give me, for each event category of e…
- `mini-315` For every event in our records that had at least one attendee, I need the amount spent per attendee on bottled…
- `mini-259` Who won the 2017 Azerbaijan Grand Prix? I'd like the winner's forename and surname, the local clock time (hour…
- `mini-265` I'm profiling drivers whose first name alone doesn't identify them. Across all races in the dataset throughout…

### 值不对（1）

- `mini-344` For a segment on strength heroes, I want to know how many superpowers are held only by heroes who have Super S…

## 变差的题（2）

按 v2 中未通过的类型归类。

### 行数不对（1）

- `dev-837` Give the hero ID of superhero with the lowest attribute value.
  - v1：`SELECT DISTINCT hero_id FROM hero_attribute WHERE attribute_value = (SELECT MIN(attribute_value) FROM hero_attribute) ORDER BY hero_id`
  - v2：`SELECT hero_id FROM hero_attribute WHERE attribute_value IS NOT NULL ORDER BY attribute_value ASC LIMIT 1`

### 超出步数（1）

- `dev-852` How many races in the year 2010 are held on grand prixs outside Asia and Europe?
  - v1：`SELECT COUNT(*) AS n FROM races r JOIN circuits c ON r.circuitId = c.circuitId WHERE r.year = 2010 AND c.country NOT IN ('Bahrain','Malaysia','China','Singapore','Japan','Korea','UAE','Turkey','Spain','Monaco','UK','Germany','Hungary','Belgium','Italy')`
  - v2：`SELECT c.country, COUNT(*) AS n FROM races r JOIN circuits c ON r.circuitId = c.circuitId WHERE r.year = 2010 GROUP BY c.country ORDER BY c.country`

题目来自 [BIRD](https://bird-bench.github.io/)，授权 CC BY-SA 4.0。

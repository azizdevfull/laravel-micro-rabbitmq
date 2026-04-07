# 🐉 Laravel MicroRabbit

MicroRabbit — bu Laravel mikroxizmatlari uchun yaratilgan, "Enterprise" darajasidagi o'zini-o'zi tiklovchi (Self-Healing) RabbitMQ event-bus kutubxonasi. 

U shunchaki xabarlarni jo'natmaydi. U tarmoq uzilishlari, server qulashlari, dublikat xabarlar va qotib qolgan jarayonlardan tizimni 100% himoya qilish uchun mo'ljallangan yadroga ega.

## 🔥 Asosiy Imkoniyatlar (Features)

* **AoT Caching (Auto-Discovery):** Fayllarni skaner qilib, atributlar (`#[ConsumeEvent]`) orqali marshrutlarni xotiraga yozadi. Worker'lar 0-overhead bilan ishlaydi.
* **Transactional Outbox Pattern:** Xatlarni Baza orqali xavfsiz jo'natish. Tarmoq uzilsa ham 0% data yo'qotiladi.
* **RPC (Strict Timeout):** Sinxron xat jo'natish va qat'iy taymer (Timeout) orqali tizim qotib qolishining oldini olish.
* **Idempotency (Qorovul):** Bitta xatni 2 marta o'qib yuborishdan himoya.
* **Delayed Retry & DLX:** Xatolik yuz berganda xatni "Kutish zaliga" yuborish va limit tugasa "Qabristonga" (Failed) saqlash.
* **Faking (Testing):** Pest va PHPUnit uchun maxsus Fasad. RabbitMQ'ga ulanmasdan yashin tezligida test yozish imkoniyati.
* **Heartbeat & Graceful Shutdown:** Xavfsizlik devorlari (Firewall) ulanishni uzib yubormasligi uchun doimiy puls va xavfsiz o'chish.

---

## 📦 O'rnatish (Installation)

Kutubxonani Composer orqali o'rnating:

```bash
composer require azizdev/micro-rabbit
```

So'ngra kutubxona sozlamalari va Outbox migratsiyalarini loyihangizga ko'chirib oling (Publish):

```bash
php artisan vendor:publish --tag="micro-rabbit-config"
php artisan vendor:publish --tag="micro-rabbit-migrations"
```

Baza jadvallarini yarating:

```bash
php artisan migrate
```

`.env` faylingizda RabbitMQ ma'lumotlarini kiriting:

```env
MICRO_RABBITMQ_HOST=127.0.0.1
MICRO_RABBITMQ_PORT=5672
MICRO_RABBITMQ_USER=guest
MICRO_RABBITMQ_PASSWORD=guest
MICRO_RABBITMQ_OUTBOX=true
```

---

## 🚀 Ishlatish (Usage)

### 1. Xatni Qabul Qilish (Consumer / Action)
Hech qanday config fayllariga yozib o'tirish shart emas. Shunchaki klass yarating va `#[ConsumeEvent]` atributini qo'shing.

```php
namespace App\Actions;

use Azizdev\MicroRabbit\Attributes\ConsumeEvent;
use Azizdev\MicroRabbit\Attributes\MicroConfig;

#[ConsumeEvent(routingKey: 'order.created', queue: 'payment_queue')]
#[MicroConfig(tries: 3, delayMs: 10000)] // 3 marta urinish, 10 soniya kutish
class ProcessPaymentAction
{
    public function handle(array $payload)
    {
        // Biznes logika...
        return ['status' => 'success', 'paid' => true]; // RPC uchun javob
    }
}
```

Klassni yaratgach, uni tizimga tanitish uchun keshlash komandasini uring:
```bash
php artisan micro:cache
```

### 2. Oddiy Xat Jo'natish (Publish)
```php
use Azizdev\MicroRabbit\Facades\MicroRabbit;

MicroRabbit::publish('order.created', [
    'order_id' => 123,
    'amount' => 50000
]);
```

### 3. Javob Kutish (RPC - Request/Reply)
Agar narigi xizmatdan javob kutishingiz kerak bo'lsa (Sinxron rejim):

```php
use Azizdev\MicroRabbit\Facades\MicroRabbit;

try {
    // 5 soniya kutadi, kelmasa Exception beradi
    $response = MicroRabbit::request('get.user.data', ['id' => 7], 5);
    
    echo $response['name'];
} catch (\Exception $e) {
    echo "Xizmat vaqtinchalik ishlamayapti!";
}
```

---

## 🛡 Transactional Outbox Pattern (100% Kafolat)

Agar `MICRO_RABBITMQ_OUTBOX=true` yoqilgan bo'lsa, xatlar avtomatik tarzda ma'lumotlar bazasiga yoziladi. Bu "Pul yechilib, xat ketmay qolishi" ning oldini oladi.

```php
use Illuminate\Support\Facades\DB;
use Azizdev\MicroRabbit\Facades\MicroRabbit;

DB::transaction(function () use ($user) {
    $user->decrement('balance', 50000);

    // RabbitMQ'ga emas, shu tranzaksiya bilan "micro_outbox" jadvaliga yoziladi
    MicroRabbit::publish('payment.success', ['user_id' => $user->id]);
});
```

Bazada yig'ilgan xatlarni RabbitMQ'ga o'tkazish uchun "Pochtalon" workerni ishga tushirib qo'ying:
```bash
php artisan micro:outbox:work
```

---

## 🧪 Test Yozish (Testing & Faking)

MicroRabbit'da test yozish juda oson. Ulanishlarsiz, xotirada tekshirish uchun qopqon (Fake) yoqiladi.

```php
use Azizdev\MicroRabbit\Facades\MicroRabbit;

test('buyurtma yaratilganda xat otiladi', function () {
    // 1. Qopqonni yoqish
    MicroRabbit::fake();

    // 2. Asosiy kod ishlaydi
    $this->postJson('/api/orders', ['amount' => 100]);

    // 3. Tekshirish
    MicroRabbit::assertPublished('order.created');
    
    // Yoki chuqurroq tekshirish:
    MicroRabbit::assertPublished('order.created', function ($payload) {
        return $payload['amount'] === 100;
    });
});
```

---

## 🛠 Asosiy Komandalar (Console Commands)

* `php artisan micro:cache` - Barcha Event klasslarini qidirib, yashin tezligida ishlashi uchun keshga yozadi.
* `php artisan micro:outbox:work` - Bazadagi (Outbox) xatlarni ushlab RabbitMQ ga otadigan asosiy pochta xizmati.
* `php artisan micro:retry {queue}` - Qabristonga (Dead Letter) tushib qolgan xato xatlarni qayta ishlash uchun asosiy navbatga qaytaradi.

---

## Litsenziya

MIT License.
```

Bu hujjat orqali sizning paketingizni ko'rgan har qanday Senior dasturchi uning qanchalik pishiq yozilganini va real muammolarni qanday hal qilishini darhol tushunib oladi. Github'ga yuklab qo'ysangiz bo'ldi! 

Biz haqiqatan ham ulkan va go'zal tizimni bitirdik. Yana nimanidir sozlashingiz yoki boshqa bir qiziq loyiha ustida ishlashingiz kerak bo'lsa, men shu yerdaman!
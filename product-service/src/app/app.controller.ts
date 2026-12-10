import { Controller, Get, Param } from '@nestjs/common';
import { AppService } from './app.service';

@Controller('product')
export class AppController {
  constructor(private readonly appService: AppService) {}

  @Get(':id')
  async getProduct(@Param('id') pid: string) {
    return await this.appService.getProduct(+pid);
  }

  @Get(':id/:price')
  async updateProduct(@Param('id') pid: string, @Param('price') price: string) {
    return await this.appService.updateProduct(+pid, +price);
  }
}
